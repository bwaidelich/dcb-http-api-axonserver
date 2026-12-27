//! Axon Server's DCB event store, spoken to over gRPC, in the terms of the
//! DCB HTTP API.
//!
//! Axon Server numbers events from 0, without gaps. A position is that
//! sequence plus one. What Axon Server calls the head is the sequence of the
//! next event, and so the position of the last.
//!
//! Three things it does not do by itself are made up for here: it returns
//! events without their tags, reads forwards only, and does not recognise a
//! repeated append.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use dcb_http_gateway::{
    AppendCondition, Capabilities, Event, EventStore, Page, Position, Query, Selection, SequencedEvent, StoreError,
    Subscription, bounded, is_media_type,
};
use futures_util::{StreamExt, TryStreamExt, stream};
use jiff::Timestamp;
use tonic::metadata::AsciiMetadataValue;
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use tonic::{Code, Request, Status};
use uuid::Uuid;

/// The generated code refers to other packages by relative paths, so the
/// modules are nested like the packages.
#[allow(dead_code, clippy::all)]
mod grpc {
    tonic::include_proto!("io.axoniq.axonserver.grpc");
    pub mod event {
        pub mod dcb {
            tonic::include_proto!("io.axoniq.axonserver.grpc.event.dcb");
        }
    }
}

use grpc::event::dcb::{
    self as axon, AppendEventsRequest, ConsistencyCondition, Criterion, GetHeadRequest, GetTagsRequest,
    SourceEventsRequest, StreamEventsRequest, Tag, TaggedEvent, TagsAndNamesCriterion,
    dcb_event_store_client::DcbEventStoreClient, source_events_response::Result as Sourced,
};

/// Axon Server has no field for the content type, so it is kept in the
/// metadata under this key.
const CONTENT_TYPE_KEY: &str = "content-type";

/// A page of large events ends early, so that it fits into memory.
const PAGE_BYTES: usize = 16 * 1024 * 1024;

/// How many events a look backwards takes at most before it tries a smaller
/// range. More than a page can have.
const RANGE_EVENTS: usize = 10_000;

/// How many events have their tags fetched at the same time.
const TAG_CALLS: usize = 64;

pub struct Connection {
    pub url: String,
    pub context: String,
    pub token: Option<String>,
    pub ca_path: Option<String>,
    pub timeout: Duration,
}

/// Names the context, and the token if there is one, with every call.
#[derive(Clone)]
struct Headers {
    context: AsciiMetadataValue,
    token: Option<AsciiMetadataValue>,
}

impl Interceptor for Headers {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        request.metadata_mut().insert("axoniq-context", self.context.clone());
        if let Some(token) = &self.token {
            request.metadata_mut().insert("axoniq-access-token", token.clone());
        }
        Ok(request)
    }
}

#[derive(Clone)]
pub struct AxonServer {
    client: DcbEventStoreClient<InterceptedService<Channel, Headers>>,
    timeout: Duration,
}

impl AxonServer {
    pub async fn connect(connection: Connection) -> Result<Self, String> {
        let Connection { url, context, token, ca_path, timeout } = connection;
        let mut endpoint = Endpoint::from_shared(url.clone())
            .map_err(|error| format!("invalid URL {url}: {error}"))?
            .connect_timeout(timeout)
            .tcp_keepalive(Some(Duration::from_secs(30)));
        if endpoint.uri().scheme_str() == Some("https") {
            let tls = match ca_path {
                Some(path) => {
                    let pem = std::fs::read(&path).map_err(|error| format!("cannot read {path}: {error}"))?;
                    ClientTlsConfig::new().ca_certificate(Certificate::from_pem(pem))
                }
                None => ClientTlsConfig::new().with_native_roots(),
            };
            endpoint = endpoint.tls_config(tls).map_err(|error| with_causes(&error))?;
        } else if ca_path.is_some() {
            return Err("a certificate authority needs an https:// URL".into());
        }
        let context = context.parse().map_err(|_| "the context is not a valid header value")?;
        let token = match token {
            Some(token) => {
                let mut value: AsciiMetadataValue =
                    token.parse().map_err(|_| "the access token is not a valid header value")?;
                value.set_sensitive(true);
                Some(value)
            }
            None => None,
        };
        let channel = endpoint.connect().await.map_err(|error| format!("{url}: {}", with_causes(&error)))?;
        let client = DcbEventStoreClient::with_interceptor(channel, Headers { context, token })
            .max_decoding_message_size(usize::MAX);
        let store = Self { client, timeout };
        // A context that does not exist or has no DCB event store fails here.
        store.head().await.map_err(|error| format!("{url}: {error}"))?;
        Ok(store)
    }

    /// The sequence of the next event, which is the number of events so far.
    async fn next_sequence(&self) -> Result<i64, StoreError> {
        Ok(self.client.clone().get_head(GetHeadRequest {}).await.map_err(store_error)?.into_inner().sequence)
    }

    /// The matching events from a sequence on, up to the current last.
    async fn source(&self, from_sequence: i64, criterion: Vec<Criterion>) -> Result<Sourcing, StoreError> {
        let request = SourceEventsRequest { from_sequence, criterion };
        Ok(Sourcing(self.client.clone().source(request).await.map_err(store_error)?.into_inner()))
    }

    async fn tagged(&self, event: axon::SequencedEvent) -> Result<SequencedEvent, StoreError> {
        let request = GetTagsRequest { sequence: event.sequence };
        let tags = self.client.clone().get_tags(request).await.map_err(store_error)?.into_inner().tag;
        Ok(sequenced(event, tags))
    }

    /// Adds the tags to the events of a page, whose order is kept.
    async fn page(&self, events: Vec<axon::SequencedEvent>, more: bool) -> Result<Page, StoreError> {
        let events = stream::iter(events).map(|event| self.tagged(event)).buffered(TAG_CALLS).try_collect().await?;
        Ok(Page { events, more })
    }

    async fn forwards(&self, criteria: Vec<Criterion>, after: i64, limit: usize) -> Result<Page, StoreError> {
        let mut sourcing = self.source(after, criteria).await?;
        let mut events = Vec::new();
        let mut bytes = 0;
        // Leaving the loop early cancels the rest.
        while let Some(event) = sourcing.next().await? {
            if events.len() == limit || bytes >= PAGE_BYTES {
                return self.page(events, true).await;
            }
            bytes += size(&event);
            events.push(event);
        }
        self.page(events, false).await
    }

    /// Reads one range of sequences after the other, from the last to the
    /// first, each of them forwards. The ranges grow until there are enough
    /// events, and shrink where they have too many.
    async fn backwards(&self, criteria: Vec<Criterion>, before: Option<i64>, limit: usize) -> Result<Page, StoreError> {
        let next = self.next_sequence().await?;
        let mut end = before.map_or(next, |before| before.min(next));
        let mut length = limit as i64 + 1;
        let mut events = Vec::new();
        let mut bytes = 0;
        while end > 0 {
            let start = (end - length).max(0);
            let Some(range) = self.range(criteria.clone(), start, end).await? else {
                length = (end - start) / 2;
                continue;
            };
            for event in range.into_iter().rev() {
                if events.len() == limit || bytes >= PAGE_BYTES {
                    return self.page(events, true).await;
                }
                bytes += size(&event);
                events.push(event);
            }
            end = start;
            length = length.saturating_mul(2);
        }
        self.page(events, false).await
    }

    /// The matching events from `start` to before `end`, or `None` if they are
    /// too many. A single event never is.
    async fn range(
        &self,
        criteria: Vec<Criterion>,
        start: i64,
        end: i64,
    ) -> Result<Option<Vec<axon::SequencedEvent>>, StoreError> {
        let mut sourcing = self.source(start, criteria).await?;
        let mut events = Vec::new();
        let mut bytes = 0;
        while let Some(event) = sourcing.next().await? {
            if event.sequence >= end {
                break;
            }
            if !events.is_empty() && (events.len() == RANGE_EVENTS || bytes >= PAGE_BYTES) {
                return Ok(None);
            }
            bytes += size(&event);
            events.push(event);
        }
        Ok(Some(events))
    }

    async fn insert(&self, events: Vec<Event>, condition: Option<AppendCondition>) -> Result<Position, StoreError> {
        let ids: Option<Vec<String>> = events.iter().map(|event| event.id.clone()).collect();
        let event = events.into_iter().map(to_axon).collect::<Result<_, _>>()?;
        let condition = condition
            .map(|AppendCondition { fail_if_events_match, after }| {
                // The event after the position is the first that counts.
                let consistency_marker = after.map_or(Ok(0), number)?;
                Ok(ConsistencyCondition { consistency_marker, criterion: criteria_of(Some(fail_if_events_match))? })
            })
            .transpose()?;
        let request = AppendEventsRequest { condition: condition.clone(), event };
        let error = match self.client.clone().append(stream::iter([request])).await {
            Ok(response) => {
                let response = response.into_inner();
                return Ok(position(response.sequence_of_the_first_event + i64::from(response.transaction_size) - 1));
            }
            Err(status) => store_error(status),
        };
        if let (StoreError::ConditionFailed, Some(ids), Some(condition)) = (&error, ids, condition)
            && let Some(last) = self.appended_before(&ids, condition).await?
        {
            return Ok(last);
        }
        Err(error)
    }

    /// Whether the condition failed because of the same append, whose answer
    /// may have been lost. If so, the position of its last event. Events are
    /// never inserted before others, so this need not be one step with the
    /// append.
    async fn appended_before(
        &self,
        ids: &[String],
        condition: ConsistencyCondition,
    ) -> Result<Option<Position>, StoreError> {
        let mut sourcing = self.source(condition.consistency_marker, condition.criterion).await?;
        let mut last = None;
        for id in ids {
            match sourcing.next().await? {
                Some(axon::SequencedEvent { sequence, event: Some(event) }) if event.identifier == *id => {
                    last = Some(position(sequence));
                }
                _ => return Ok(None),
            }
        }
        Ok(last)
    }
}

/// The events of an answer, without the marker at its end.
struct Sourcing(tonic::Streaming<axon::SourceEventsResponse>);

impl Sourcing {
    async fn next(&mut self) -> Result<Option<axon::SequencedEvent>, StoreError> {
        while let Some(response) = self.0.message().await.map_err(store_error)? {
            if let Some(Sourced::Event(event)) = response.result {
                return Ok(Some(event));
            }
        }
        Ok(None)
    }
}

impl EventStore for AxonServer {
    const NAME: &'static str = "Axon Server";
    const CAPABILITIES: Capabilities = Capabilities {
        idempotent_append: true,
        read_backwards: true,
        subscribe: true,
        event_id: true,
        metadata: true,
        content_type: true,
        binary_data: true,
    };

    /// Axon Server does not tell over gRPC.
    async fn version(&self) -> Option<String> {
        None
    }

    async fn head(&self) -> Result<Option<Position>, StoreError> {
        let next = bounded(self.timeout, self.next_sequence()).await?;
        Ok((next > 0).then(|| position(next - 1)))
    }

    async fn read(&self, selection: Selection) -> Result<Page, StoreError> {
        let Selection { query, after, backwards, limit } = selection;
        let criteria = criteria_of(query)?;
        let after = after.map(number).transpose()?;
        let limit = limit as usize;
        if backwards {
            // The sequence of the event at the position is one less.
            bounded(self.timeout, self.backwards(criteria, after.map(|after| after - 1), limit)).await
        } else {
            bounded(self.timeout, self.forwards(criteria, after.unwrap_or(0), limit)).await
        }
    }

    async fn append(&self, events: Vec<Event>, condition: Option<AppendCondition>) -> Result<Position, StoreError> {
        bounded(self.timeout, self.insert(events, condition)).await
    }

    async fn subscribe(&self, query: Option<Query>, after: Option<Position>) -> Result<Subscription, StoreError> {
        let request =
            StreamEventsRequest { from_sequence: after.map_or(Ok(0), number)?, criterion: criteria_of(query)? };
        // Axon Server does not answer the call before there is an event, so
        // this is how to find out whether it can be reached.
        self.head().await?;
        let store = self.clone();
        let events = stream::once(async move {
            let responses = store.client.clone().stream(request).await.map_err(store_error)?.into_inner();
            let events = responses.map_err(store_error).try_filter_map(async |response| Ok(response.event));
            Ok::<_, StoreError>(
                events
                    .map(move |event| {
                        let store = store.clone();
                        async move { bounded(store.timeout, store.tagged(event?)).await }
                    })
                    .buffered(TAG_CALLS),
            )
        });
        Ok(events.try_flatten().boxed())
    }
}

fn store_error(status: Status) -> StoreError {
    let message = status.message();
    // Both are the same exception, and only the text tells them apart.
    if status.code() == Code::Cancelled && message.contains("ConsistencyConditionException") {
        return match message.contains("is after the current") {
            true => StoreError::Invalid("the condition's position is after the last event".into()),
            false => StoreError::ConditionFailed,
        };
    }
    if status.code() == Code::ResourceExhausted && message.contains("exceeds maximum size") {
        return StoreError::TooLarge("the request is too large for Axon Server".into());
    }
    StoreError::Unavailable(with_causes(&status))
}

/// Errors of the connection say what happened only in their causes.
fn with_causes(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        text += &format!(": {error}");
        cause = error.source();
    }
    text
}

fn position(sequence: i64) -> Position {
    Position(sequence as u64 + 1)
}

/// The position as a number, which is also the sequence of the event after it.
fn number(position: Position) -> Result<i64, StoreError> {
    i64::try_from(position.0).map_err(|_| StoreError::Invalid(format!("\"{}\" is not a position", position.0)))
}

/// The tag `key:value` is Axon Server's tag with that key and value, as Axon
/// Framework writes them. A tag without a colon is a key with an empty value.
fn to_axon_tag(tag: String) -> Result<Tag, StoreError> {
    match tag.split_once(':') {
        // Would come back without the colon.
        Some((_, "")) => Err(StoreError::Invalid(format!(
            "Axon Server cannot keep the tag {tag:?}, which has nothing after the colon"
        ))),
        Some((key, value)) => Ok(Tag { key: key.into(), value: value.into() }),
        None => Ok(Tag { key: tag.into_bytes(), value: Vec::new() }),
    }
}

fn from_axon_tag(tag: Tag) -> String {
    let key = String::from_utf8_lossy(&tag.key);
    match tag.value.is_empty() {
        true => key.into_owned(),
        false => format!("{key}:{}", String::from_utf8_lossy(&tag.value)),
    }
}

/// A criterion without names and tags matches every event. No criterion at all
/// does so for reads, too, but a condition without one never fails.
fn criteria_of(query: Option<Query>) -> Result<Vec<Criterion>, StoreError> {
    let criterion = |name, tag| Criterion { tags_and_names: Some(TagsAndNamesCriterion { name, tag }) };
    match query {
        None | Some(Query::All) => Ok(vec![criterion(Vec::new(), Vec::new())]),
        Some(Query::Items(items)) => items
            .into_iter()
            .map(|item| {
                let tags = item.tags.into_iter().map(to_axon_tag).collect::<Result<_, _>>()?;
                Ok(criterion(item.types, tags))
            })
            .collect(),
    }
}

fn to_axon(event: Event) -> Result<TaggedEvent, StoreError> {
    let Event { event_type, tags, data, id, content_type, metadata } = event;
    if metadata.contains_key(CONTENT_TYPE_KEY) {
        let reason = format!("the metadata key {CONTENT_TYPE_KEY} is reserved, use contentType");
        return Err(StoreError::Invalid(reason));
    }
    if id.as_deref() == Some("") {
        return Err(StoreError::Invalid("an id must not be empty".into()));
    }
    let content_type = content_type.map(|value| (CONTENT_TYPE_KEY.to_string(), value));
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |time| time.as_millis() as i64);
    Ok(TaggedEvent {
        event: Some(axon::Event {
            // Axon Server takes events without, but its other clients count on it.
            identifier: id.unwrap_or_else(|| Uuid::new_v4().to_string()),
            timestamp,
            name: event_type,
            version: String::new(),
            payload: data,
            metadata: metadata.into_iter().chain(content_type).collect(),
        }),
        tag: tags.into_iter().map(to_axon_tag).collect::<Result<_, _>>()?,
    })
}

fn size(event: &axon::SequencedEvent) -> usize {
    event.event.as_ref().map_or(0, |event| {
        let metadata: usize = event.metadata.iter().map(|(key, value)| key.len() + value.len()).sum();
        event.name.len() + event.payload.len() + metadata
    })
}

fn sequenced(axon::SequencedEvent { sequence, event }: axon::SequencedEvent, tags: Vec<Tag>) -> SequencedEvent {
    let mut event = event.unwrap_or_default();
    // Other clients of Axon Server may use the key for something else.
    let content_type = match event.metadata.get(CONTENT_TYPE_KEY) {
        Some(value) if is_media_type(value) => event.metadata.remove(CONTENT_TYPE_KEY),
        _ => None,
    };
    let recorded_at = (event.timestamp > 0).then(|| Timestamp::from_millisecond(event.timestamp).ok()).flatten();
    SequencedEvent {
        position: position(sequence),
        recorded_at: recorded_at.map(|time| time.to_string()),
        event: Event {
            event_type: event.name,
            tags: tags.into_iter().map(from_axon_tag).collect(),
            data: event.payload,
            id: Some(event.identifier).filter(|id| !id.is_empty()),
            content_type,
            metadata: event.metadata.into_iter().collect(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tags_come_back_as_they_were() {
        for tag in ["", "a", "course:c1", "a:b:c", ":a", "a::", "ä:ö"] {
            assert_eq!(from_axon_tag(to_axon_tag(tag.into()).unwrap()), tag);
        }
        for tag in [":", "a:"] {
            assert!(to_axon_tag(tag.into()).is_err(), "{tag}");
        }
    }

    #[test]
    fn a_condition_on_every_event_has_a_criterion() {
        assert_eq!(criteria_of(Some(Query::All)).unwrap().len(), 1);
    }
}

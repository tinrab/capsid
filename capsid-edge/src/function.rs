use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{self, Poll},
    time::Duration,
};

use capsid_core::{Category, len_u64, millis, units::MIB};
use capsid_error::{Error, Result};
use capsid_host::net::body;
use capsid_model::{
    CallId, FunctionId, RouteId,
    access::Principal,
    edge::{
        TableRoute,
        calls::{Reply, RouteCall, Step},
    },
    function::{
        Answer, Format, MAX_PARTS, MAX_PAYLOAD_BYTES, NewCall, Outcome, Parameters, Part,
        PartRequest, Payload, StreamPage, StreamRequest,
    },
};
use http_body_util::BodyExt as _;
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode,
    body::{Body, Bytes, Frame, Incoming, SizeHint},
    header::{self, HeaderName, HeaderValue},
};
use serde::de::IgnoredAny;
use tokio::{
    sync::mpsc,
    time::{self, Instant},
};

use crate::{
    admission::Queued, body::ResponseBody, clock::Clock, memory::Held, meter::Meter,
    refusal::Refusal, request::Context, upstream::Upstream,
};

const POLL_TIMEOUT: Duration = Duration::from_secs(5);

// How long an edge tries to reach a leader, which may be a new one.
const LEADER_TIMEOUT: Duration = Duration::from_secs(30);

const RETRY_INTERVAL: Duration = Duration::from_millis(200);

// Pieces of a response that the client hasn't taken yet.
const BUFFERED: usize = 4;

// Results of earlier calls are below the route's path, here.
const CALLS: &str = "calls";

const PREFER: HeaderName = HeaderName::from_static("prefer");

const PREFERENCE_APPLIED: HeaderName = HeaderName::from_static("preference-applied");

const RESPOND_ASYNC: &str = "respond-async";

const CALL_HEADER: HeaderName = HeaderName::from_static("capsid-call");

const JSON: HeaderValue = HeaderValue::from_static("application/json");

const EVENTS: &str = "text/event-stream";

const LINES: &str = "application/x-ndjson";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Streamed {
    Events,
    Lines,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Wait,
    Async,
    Stream(Streamed),
}

impl Mode {
    fn of(headers: &HeaderMap) -> Self {
        let lists = |name: HeaderName, wanted: &str| {
            headers
                .get_all(name)
                .iter()
                .filter_map(|value| value.to_str().ok())
                .flat_map(|value| value.split(','))
                .filter_map(|item| item.split(';').next())
                .any(|item| item.trim().eq_ignore_ascii_case(wanted))
        };
        if lists(PREFER, RESPOND_ASYNC) {
            Self::Async
        } else if lists(header::ACCEPT, EVENTS) {
            Self::Stream(Streamed::Events)
        } else if lists(header::ACCEPT, LINES) {
            Self::Stream(Streamed::Lines)
        } else {
            Self::Wait
        }
    }
}

// What a request below the route's path asks for.
enum Asked {
    Call { method: Option<String> },
    Result(CallId),
    Cancel(CallId),
}

impl Asked {
    fn of(method: &Method, route: &str, path: &str) -> Option<Self> {
        let below = path.strip_prefix(route.trim_end_matches('/'))?;
        let segments: Vec<&str> = below.split('/').filter(|part| !part.is_empty()).collect();
        match (method, segments.as_slice()) {
            (&Method::POST, []) => Some(Self::Call { method: None }),
            (&Method::POST, [name]) if *name != CALLS => Some(Self::Call {
                method: Some((*name).to_owned()),
            }),
            (&Method::GET, [CALLS, call]) => call.parse().ok().map(Self::Result),
            (&Method::DELETE, [CALLS, call]) => call.parse().ok().map(Self::Cancel),
            _ => None,
        }
    }
}

// The way to one function for one caller.
#[derive(Clone)]
struct Line {
    upstream: Arc<dyn Upstream>,

    route: RouteId,

    function: FunctionId,

    caller: Principal,
}

impl Line {
    // Every step can be repeated: a call has the ID that the edge gave it.
    async fn ask(&self, step: Step) -> Result<Reply> {
        let patience = Instant::now() + LEADER_TIMEOUT;
        loop {
            let call = RouteCall {
                route: self.route,
                function: self.function,
                caller: self.caller.clone(),
                step: step.clone(),
            };
            match self.upstream.call(call).await {
                Err(error)
                    if matches!(
                        error.category(),
                        Category::Busy | Category::TimedOut | Category::Internal
                    ) && Instant::now() < patience =>
                {
                    time::sleep(RETRY_INTERVAL).await;
                }
                reply => return reply,
            }
        }
    }

    async fn answer(&self, call: CallId, wait: Duration) -> Result<Option<Answer>> {
        let wait_ms = millis(wait);
        match self.ask(Step::Answer { call, wait_ms }).await? {
            Reply::Answer(answer) => Ok(answer.map(|answer| *answer)),
            _ => Err(Error::unexpected_reply("the controller")),
        }
    }

    async fn follow(&self, request: StreamRequest) -> Result<StreamPage> {
        match self.ask(Step::Stream(request)).await? {
            Reply::Stream(page) => Ok(page),
            _ => Err(Error::unexpected_reply("the controller")),
        }
    }
}

// A call that its client waits for. It is cancelled when the client leaves.
struct Open {
    line: Line,

    call: CallId,

    ended: bool,

    _queued: Queued,
}

impl Open {
    // The client gets the result now, and nobody asks for it again.
    async fn received(mut self) {
        self.ended = true;
        let step = Step::Received { call: self.call };
        // The result expires by itself.
        let _ = self.line.ask(step).await;
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        if self.ended {
            return;
        }

        let (line, call) = (self.line.clone(), self.call);
        tokio::spawn(async move {
            // Without a leader, the call goes on until it ends.
            let _ = line.ask(Step::Cancel { call }).await;
        });
    }
}

pub(crate) struct Called<'a> {
    pub route: &'a TableRoute,

    pub function: FunctionId,

    pub caller: Principal,

    pub path: &'a str,

    pub clock: Clock,
}

pub(crate) async fn answer(
    context: &Context,
    called: Called<'_>,
    request: Request<Incoming>,
) -> Result<Response<ResponseBody>, Refusal> {
    let Called {
        route,
        function,
        caller,
        path,
        clock,
    } = called;
    let line = Line {
        upstream: Arc::clone(&context.upstream),
        route: route.id,
        function,
        caller,
    };
    let asked = Asked::of(request.method(), &route.path, path).ok_or(Refusal::NoRoute)?;
    let queued = context.admission.queue(route)?;
    let method = match asked {
        Asked::Call { method } => method,
        Asked::Result(call) => {
            let meter = Meter::start(&context.upstream, route.id);
            let open = Earlier { queued, clock };
            let response = earlier(line, call, open).await?;
            return Ok(response.map(|body| Metered { body, meter }.boxed_unsync()));
        }
        Asked::Cancel(call) => {
            let cancelled = line.ask(Step::Cancel { call }).await;
            cancelled.map_err(|error| refused(&error))?;
            return Ok(respond(StatusCode::NO_CONTENT, call, Bytes::new()));
        }
    };
    let mode = Mode::of(request.headers());
    let most = u64::from(route.limits.body_mib).min(len_u64(MAX_PARTS)) * MIB;
    let sending = async {
        let mut held = context.memory.hold(route.project);
        let body = read(request.into_body(), most, &mut held, &clock).await?;
        let input = input(method.as_deref(), &body)?;
        let call = submit(&line, input, mode).await?;
        Ok::<_, Refusal>((call, body.len()))
    };
    let (call, sent) = tokio::select! {
        call = sending => call?,
        () = clock.run_out() => return Err(Refusal::TimedOut),
    };
    clock.touch();
    let meter = Meter::start(&context.upstream, route.id);
    meter.bytes(sent);
    let metered = |response: Response<ResponseBody>| {
        response.map(|body| Metered { body, meter }.boxed_unsync())
    };
    if mode == Mode::Async {
        let mut response = respond(StatusCode::ACCEPTED, call, running(call));
        let location = format!("{}/{CALLS}/{call}", route.path.trim_end_matches('/'));
        let location = HeaderValue::from_str(&location).map_err(Refusal::failed)?;
        let headers = response.headers_mut();
        headers.insert(header::LOCATION, location);
        headers.insert(PREFERENCE_APPLIED, HeaderValue::from_static(RESPOND_ASYNC));
        return Ok(metered(response));
    }

    let open = Open {
        line,
        call,
        ended: false,
        _queued: queued,
    };
    let ticking = clock.clone();
    let answering = async {
        match mode {
            Mode::Stream(format) => stream(open, format, clock).await,
            _ => wait(open, clock).await,
        }
    };
    tokio::select! {
        response = answering => response.map(metered),
        () = ticking.run_out() => Err(Refusal::TimedOut),
    }
}

// Reads a body, and counts what it holds, so that slow clients can't fill the
// memory with what they haven't sent.
async fn read(
    mut incoming: Incoming,
    most: u64,
    held: &mut Held,
    clock: &Clock,
) -> Result<Vec<u8>, Refusal> {
    let mut body = Vec::new();
    while let Some(frame) = incoming.frame().await {
        let Ok(data) = frame.map_err(Refusal::invalid)?.into_data() else {
            continue;
        };
        clock.touch();
        let length = len_u64(body.len() + data.len());
        if length > most {
            return Err(Refusal::TooLarge);
        }

        held.grow(length)?;
        body.extend_from_slice(&data);
    }
    Ok(body)
}

// The fields of a JSON object are the function's keyword arguments. The
// document goes on as it is, so numbers keep every digit.
fn input(method: Option<&str>, body: &[u8]) -> Result<Vec<u8>, Refusal> {
    let Ok(text) = str::from_utf8(body).map(str::trim_ascii) else {
        return Err(Refusal::Arguments);
    };
    let arguments = if text.is_empty() { "{}" } else { text };
    if !arguments.starts_with('{') || serde_json::from_str::<IgnoredAny>(arguments).is_err() {
        return Err(Refusal::Arguments);
    }

    let method = serde_json::to_string(&method).map_err(Refusal::failed)?;
    Ok(format!(r#"{{"method":{method},"kwargs":{arguments}}}"#).into_bytes())
}

async fn submit(line: &Line, input: Vec<u8>, mode: Mode) -> Result<CallId, Refusal> {
    let mut payload = Payload {
        format: Format::Json,
        data: Vec::new(),
        parts: Vec::new(),
    };
    if input.len() <= MAX_PAYLOAD_BYTES {
        payload.data = input;
    } else {
        for data in input.chunks(MAX_PAYLOAD_BYTES) {
            let part = Part {
                data: data.to_vec(),
            };
            match line.ask(Step::KeepPart(part)).await {
                Ok(Reply::Kept(kept)) => payload.parts.push(kept.digest),
                Ok(_) => return Err(Refusal::Failed),
                Err(error) => return Err(refused(&error)),
            }
        }
    }

    let call = CallId::new();
    let new = NewCall {
        id: call,
        input: payload,
        parameters: Parameters::default(),
        stream: matches!(mode, Mode::Stream(_)),
    };
    line.ask(Step::Submit(Box::new(new)))
        .await
        .map_err(|error| refused(&error))?;
    Ok(call)
}

fn refused(error: &Error) -> Refusal {
    match error.category() {
        Category::NotFound => Refusal::NoRoute,
        Category::InvalidInput => Refusal::TooLarge,
        Category::QuotaExceeded => Refusal::Busy,
        _ => Refusal::Unavailable,
    }
}

async fn wait(open: Open, clock: Clock) -> Result<Response<ResponseBody>, Refusal> {
    loop {
        let answer = open.line.answer(open.call, POLL_TIMEOUT).await;
        if let Some(answer) = answer.map_err(|error| refused(&error))? {
            let call = open.call;
            let value = ended(answer)?;
            if value.parts.is_empty() {
                // The client needn't wait for it.
                tokio::spawn(open.received());
                return Ok(respond(StatusCode::OK, call, value.data.into()));
            }
            return Ok(in_parts(
                open.line.clone(),
                call,
                value.parts.len(),
                Reader::Waiting(open, clock),
            ));
        }
    }
}

// The result of a call that nobody waited for. It stays until it expires, so
// the client can ask again.
async fn earlier(
    line: Line,
    call: CallId,
    open: Earlier,
) -> Result<Response<ResponseBody>, Refusal> {
    let answer = line.answer(call, Duration::ZERO).await;
    let Some(answer) = answer.map_err(|error| refused(&error))? else {
        return Ok(respond(StatusCode::ACCEPTED, call, running(call)));
    };
    let value = ended(answer)?;
    Ok(if value.parts.is_empty() {
        respond(StatusCode::OK, call, value.data.into())
    } else {
        in_parts(line, call, value.parts.len(), Reader::Earlier(open))
    })
}

// A function's own error may say more than its callers should know, so only
// its project reads it, with `capsid function call`.
fn ended(answer: Answer) -> Result<Payload, Refusal> {
    match answer.outcome {
        Some(Outcome::Returned { value }) if value.format == Format::Json => Ok(value),
        Some(Outcome::Returned { .. } | Outcome::Raised { .. }) => Err(Refusal::Raised),
        Some(Outcome::TimedOut { .. }) => Err(Refusal::TimedOut),
        Some(Outcome::Failed { .. }) => Err(Refusal::Failed),
        Some(Outcome::Cancelled) => Err(Refusal::Cancelled),
        None => Err(Refusal::NoRoute),
    }
}

fn running(call: CallId) -> Bytes {
    format!(r#"{{"call":"{call}"}}"#).into()
}

fn respond(status: StatusCode, call: CallId, body: Bytes) -> Response<ResponseBody> {
    let content = (!body.is_empty()).then_some(JSON);
    describe(status, call, content, body::full(body))
}

fn describe(
    status: StatusCode,
    call: CallId,
    content: Option<HeaderValue>,
    body: ResponseBody,
) -> Response<ResponseBody> {
    let mut response = Response::new(body);
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Some(content) = content {
        headers.insert(header::CONTENT_TYPE, content);
    }

    if let Ok(call) = HeaderValue::from_str(&call.to_string()) {
        headers.insert(CALL_HEADER, call);
    }
    response
}

// What a task sends to the client, piece by piece.
struct Pieces(mpsc::Receiver<Result<Bytes>>);

impl Body for Pieces {
    type Data = Bytes;

    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut task::Context<'_>,
    ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        self.0
            .poll_recv(context)
            .map(|piece| piece.map(|piece| piece.map(Frame::data).map_err(Error::into_io)))
    }
}

struct Metered {
    body: ResponseBody,

    meter: Meter,
}

impl Body for Metered {
    type Data = Bytes;

    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut task::Context<'_>,
    ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        let polled = Pin::new(&mut self.body).poll_frame(context);
        if let Poll::Ready(Some(Ok(frame))) = &polled {
            self.meter.bytes(frame.data_ref().map_or(0, Bytes::len));
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

// A request for a result, which takes a place in the route's queue until it has
// all of it.
struct Earlier {
    queued: Queued,

    clock: Clock,
}

enum Reader {
    Waiting(Open, Clock),
    Earlier(Earlier),
}

fn in_parts(line: Line, call: CallId, count: usize, reader: Reader) -> Response<ResponseBody> {
    let (sender, receiver) = mpsc::channel(BUFFERED);
    let (clock, open, queued) = match reader {
        Reader::Waiting(open, clock) => (clock, Some(open), None),
        Reader::Earlier(Earlier { queued, clock }) => (clock, None, Some(queued)),
    };
    let ticking = clock.clone();
    let sending = async move {
        let _queued = queued;
        for index in 0..count {
            let piece = match line
                .ask(Step::ResultPart(PartRequest { call, index }))
                .await
            {
                Ok(Reply::Part(part)) => Ok(part.data.into()),
                Ok(_) => Err(Error::unexpected_reply("the controller")),
                Err(error) => Err(error),
            };
            let broken = piece.is_err();
            if sender.send(piece).await.is_err() || broken {
                return;
            }

            clock.touch();
        }

        if let Some(open) = open {
            open.received().await;
        }
    };
    tokio::spawn(async move {
        tokio::select! {
            () = sending => {}
            // The client stopped reading.
            () = ticking.run_out() => {}
        }
    });
    describe(
        StatusCode::OK,
        call,
        Some(JSON),
        Pieces(receiver).boxed_unsync(),
    )
}

// Answers once there is something to send, so that a call that fails before
// that still gets a status of its own.
async fn stream(
    open: Open,
    format: Streamed,
    clock: Clock,
) -> Result<Response<ResponseBody>, Refusal> {
    let mut request = StreamRequest {
        call: open.call,
        attempt: None,
        offset: 0,
        wait_ms: millis(POLL_TIMEOUT),
    };
    let first = loop {
        let page = open.line.follow(request.clone()).await;
        let page = page.map_err(|error| refused(&error))?;
        (request.attempt, request.offset) = (page.attempt, page.offset);
        if !page.data.is_empty() || page.ended.is_some() {
            break page;
        }
    };
    if first.data.is_empty()
        && let Some(answer) = first.ended.clone()
    {
        ended(answer)?;
    }

    clock.touch();
    let call = open.call;
    let (sender, receiver) = mpsc::channel(BUFFERED);
    tokio::spawn(async move {
        tokio::select! {
            () = pump(open, format, first, request, &sender, &clock) => {}
            () = clock.run_out() => {
                let _ = sender.try_send(Err(Error::timed_out("the stream was silent for too long")));
            }
        }
    });
    let content = HeaderValue::from_static(match format {
        Streamed::Events => EVENTS,
        Streamed::Lines => LINES,
    });
    Ok(describe(
        StatusCode::OK,
        call,
        Some(content),
        Pieces(receiver).boxed_unsync(),
    ))
}

async fn pump(
    open: Open,
    format: Streamed,
    mut page: StreamPage,
    mut request: StreamRequest,
    sender: &mpsc::Sender<Result<Bytes>>,
    clock: &Clock,
) {
    let mut events = Events::default();
    loop {
        if !page.data.is_empty() {
            let piece = match format {
                Streamed::Events => events.write(&page.data),
                Streamed::Lines => page.data,
            };
            if sender.send(Ok(piece.into())).await.is_err() {
                return;
            }

            clock.touch();
        }

        if let Some(answer) = page.ended {
            if let Err(refusal) = ended(answer) {
                let last = match format {
                    Streamed::Events => {
                        Ok(format!("event: error\ndata: {}\n\n", refusal.body()).into())
                    }
                    // Any line could be one of the function's own.
                    Streamed::Lines => Err(Error::internal("the call failed")),
                };
                let _ = sender.send(last).await;
            }

            open.received().await;
            return;
        }

        // A client may leave while the function is silent.
        let next = tokio::select! {
            next = open.line.follow(request.clone()) => next,
            () = sender.closed() => return,
        };
        page = match next {
            Ok(page) => page,
            Err(error) => {
                let _ = sender.send(Err(error)).await;
                return;
            }
        };
        (request.attempt, request.offset) = (page.attempt, page.offset);
    }
}

// Writes lines of JSON as server-sent events, whatever pieces they come in.
#[derive(Default)]
struct Events {
    inside: bool,
}

impl Events {
    fn write(&mut self, data: &[u8]) -> Vec<u8> {
        let mut events = Vec::with_capacity(data.len() + data.len() / 8);
        for piece in data.split_inclusive(|byte| *byte == b'\n') {
            if !self.inside {
                events.extend_from_slice(b"data: ");
            }

            events.extend_from_slice(piece);
            self.inside = !piece.ends_with(b"\n");
            if !self.inside {
                events.push(b'\n');
            }
        }
        events
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_events_are_the_same_whatever_pieces_the_lines_come_in() {
        let lines = b"{\"a\":1}\n\"two\"\n";
        let whole = Events::default().write(lines);
        assert_eq!(whole, b"data: {\"a\":1}\n\ndata: \"two\"\n\n");
        for cut in 0..lines.len() {
            let mut events = Events::default();
            let mut pieces = events.write(&lines[..cut]);
            pieces.extend(events.write(&lines[cut..]));
            assert_eq!(pieces, whole);
        }
    }

    #[test]
    fn test_only_one_json_object_becomes_arguments() -> Result {
        let sent = input(Some("say"), br#" {"text":"hi","n":1e400} "#)
            .map_err(|refusal| format!("{refusal:?}"))?;
        assert_eq!(
            str::from_utf8(&sent)?,
            r#"{"method":"say","kwargs":{"text":"hi","n":1e400}}"#
        );
        assert!(input(None, b"").is_ok());
        for body in [
            &b"[1]"[..],
            b"1",
            b"{",
            br#"{}, "method": "other""#,
            b"{\"a\":\"\xff\"}",
        ] {
            assert_eq!(input(None, body).err(), Some(Refusal::Arguments));
        }
        Ok(())
    }

    #[test]
    fn test_a_path_below_the_route_names_a_method_or_an_earlier_call() {
        let call = CallId::new();
        let asked = |method, path: &str| Asked::of(&method, "/embed", path);
        assert!(matches!(
            asked(Method::POST, "/embed"),
            Some(Asked::Call { method: None })
        ));
        assert!(matches!(
            asked(Method::POST, "/embed/encode"),
            Some(Asked::Call { method: Some(name) }) if name == "encode"
        ));
        let earlier = format!("/embed/calls/{call}");
        assert!(matches!(asked(Method::GET, &earlier), Some(Asked::Result(id)) if id == call));
        assert!(matches!(asked(Method::DELETE, &earlier), Some(Asked::Cancel(id)) if id == call));
        assert!(asked(Method::GET, "/embed").is_none());
        assert!(asked(Method::POST, "/embed/calls").is_none());
        assert!(asked(Method::POST, "/embed/a/b").is_none());
    }
}

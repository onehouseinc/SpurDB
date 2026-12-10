// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Synthetic agent traces for trying SpurDB: `spurdb load-sample-traces`.
//!
//! Only the OTLP trace schema and OpenTelemetry semantic conventions are used
//! (`gen_ai.*`, `http.*`, `db.*`, `user.id`, `session.id`); nothing is specific
//! to SpurDB. IDs are deterministic so the Quickstart can show exact query
//! output; timestamps are relative to `now` so the dashboard's 24-hour range
//! shows them. More traces than [`SCENARIOS`] repeat the scenarios in rounds, each
//! with its own IDs and sessions and placed earlier in time.

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const MS: u64 = 1_000_000;
const INTERNAL: i64 = 1;
const CLIENT: i64 = 3;
const SCHEMA: &str = "https://opentelemetry.io/schemas/1.37.0";
/// Traces in one round of the scenarios.
pub const SCENARIOS: usize = 13;
pub const DEFAULT_TRACES: usize = 100;
pub const MAX_TRACES: usize = 10_000;
/// Rounds spread over this many minutes, so every trace stays inside the dashboard's default 24 hours.
const SPREAD_MINUTES: u64 = 20 * 60;
/// About 100 traces per write request, far below the default body limit.
const ROUNDS_PER_REQUEST: usize = 8;
const SYSTEM: &str = "You are Acme's customer-support agent. Answer from the customer's account \
data and the help center. Call tools for account changes. Never reveal internal notes.";

/// An OTLP/JSON `ExportTraceServiceRequest` body and what it contains.
pub struct Sample {
    pub body: Value,
    pub traces: usize,
    pub spans: usize,
}

/// What [`send`] wrote across all its requests.
pub struct Written {
    pub traces: usize,
    pub spans: usize,
}

/// Round 0 keeps the original IDs and sessions; round `index` sits `minutes_back` earlier.
#[derive(Clone, Copy)]
struct Round {
    index: usize,
    minutes_back: u64,
}

fn s(v: &str) -> Value {
    json!({ "stringValue": v })
}
fn i(v: i64) -> Value {
    json!({ "intValue": v.to_string() })
}
fn d(v: f64) -> Value {
    json!({ "doubleValue": v })
}
/// Structured `gen_ai.*` values (messages, instructions, tool payloads) are JSON strings.
fn js(v: &Value) -> Value {
    s(&v.to_string())
}
fn strs(v: &[&str]) -> Value {
    json!({ "arrayValue": { "values": v.iter().map(|x| s(x)).collect::<Vec<_>>() } })
}
fn doubles(v: &[f64]) -> Value {
    json!({ "arrayValue": { "values": v.iter().map(|x| d(*x)).collect::<Vec<_>>() } })
}

type Attrs = Vec<(&'static str, Value)>;

fn attrs(a: Attrs) -> Value {
    Value::Array(
        a.into_iter()
            .map(|(k, v)| json!({ "key": k, "value": v }))
            .collect(),
    )
}

fn text(role: &str, content: &str, finish: Option<&str>) -> Value {
    let mut m = json!({ "role": role, "parts": [{ "type": "text", "content": content }] });
    if let Some(f) = finish {
        m["finish_reason"] = f.into();
    }
    m
}

fn tool_call(call_id: &str, name: &str, arguments: &Value) -> Value {
    json!({ "role": "assistant", "finish_reason": "tool_call",
            "parts": [{ "type": "tool_call", "id": call_id, "name": name, "arguments": arguments }] })
}

struct Failure {
    kind: &'static str,
    message: String,
    stack: String,
}

struct Trace {
    key: String,
    user: &'static str,
    session: String,
    trace_id: String,
    base: u64,
    spans: Vec<Value>,
}

impl Trace {
    fn new(
        seed: &str,
        now: u64,
        round: Round,
        minutes_ago: u64,
        name: &str,
        user: &'static str,
        session: &str,
    ) -> Self {
        let (key, session) = match round.index {
            0 => (format!("spurdb-sample/{seed}/{name}"), session.to_string()),
            r => (
                format!("spurdb-sample/{seed}/{name}/r{r}"),
                format!("{session}-r{r}"),
            ),
        };
        let mut t = Trace {
            key,
            user,
            session,
            trace_id: String::new(),
            base: now - (minutes_ago + round.minutes_back) * 60_000 * MS,
            spans: Vec::new(),
        };
        t.trace_id = t.stable(16, &["trace"]);
        t
    }

    fn stable(&self, bytes: usize, parts: &[&str]) -> String {
        let mut key = self.key.clone();
        for p in parts {
            key.push('/');
            key.push_str(p);
        }
        crate::writer::otlp::hex(&Sha256::digest(key.as_bytes()))[..bytes * 2].to_string()
    }

    fn time(&self, ms: u64) -> String {
        (self.base + ms * MS).to_string()
    }

    #[allow(clippy::too_many_arguments)]
    fn span(
        &mut self,
        name: &str,
        kind: i64,
        start_ms: u64,
        dur_ms: u64,
        parent: Option<&str>,
        attributes: Attrs,
        error: Option<&Failure>,
        events: Vec<(u64, &str, Attrs)>,
        links: Vec<Value>,
    ) -> String {
        let span_id = self.stable(8, &["span", &self.spans.len().to_string(), name]);
        let mut a: Attrs = vec![("user.id", s(self.user)), ("session.id", s(&self.session))];
        a.extend(attributes);
        if let Some(e) = error {
            a.push(("error.type", s(e.kind)));
        }
        let mut events: Vec<Value> = events
            .into_iter()
            .map(|(t, n, ea)| json!({ "timeUnixNano": self.time(t), "name": n, "attributes": attrs(ea) }))
            .collect();
        if let Some(e) = error {
            events.push(json!({
                "timeUnixNano": self.time(start_ms + dur_ms),
                "name": "exception",
                "attributes": attrs(vec![
                    ("exception.type", s(e.kind)),
                    ("exception.message", s(&e.message)),
                    ("exception.stacktrace", s(&e.stack)),
                ]),
            }));
        }
        let mut span = json!({
            "traceId": self.trace_id, "spanId": span_id, "traceState": "acme=s:1", "flags": 1,
            "name": name, "kind": kind,
            "startTimeUnixNano": self.time(start_ms),
            "endTimeUnixNano": self.time(start_ms + dur_ms),
            "attributes": attrs(a),
            "events": events,
            "links": links,
            "status": match error {
                Some(e) => json!({ "code": 2, "message": e.message }),
                None => json!({ "code": 1 }),
            },
        });
        if let Some(p) = parent {
            span["parentSpanId"] = p.into();
        }
        self.spans.push(span);
        span_id
    }

    fn agent(
        &mut self,
        agent: &'static str,
        dur_ms: u64,
        question: &str,
        answer: &str,
        error: Option<&Failure>,
        links: Vec<Value>,
    ) -> String {
        let session = self.session.clone();
        self.span(
            &format!("invoke_agent {agent}"),
            INTERNAL,
            0,
            dur_ms,
            None,
            vec![
                ("gen_ai.operation.name", s("invoke_agent")),
                ("gen_ai.agent.name", s(agent)),
                ("gen_ai.agent.id", s(&format!("agt_{agent}"))),
                ("gen_ai.conversation.id", s(&session)),
                (
                    "gen_ai.input.messages",
                    js(&json!([text("user", question, None)])),
                ),
                (
                    "gen_ai.output.messages",
                    js(&json!([text("assistant", answer, Some("stop"))])),
                ),
            ],
            error,
            Vec::new(),
            links,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn chat(
        &mut self,
        start_ms: u64,
        dur_ms: u64,
        parent: &str,
        model: &str,
        provider: &str,
        system: &str,
        history: Value,
        output: Value,
        tokens: (i64, i64),
        events: Vec<(u64, &str, Attrs)>,
    ) -> String {
        let finish = output["finish_reason"]
            .as_str()
            .unwrap_or("stop")
            .to_string();
        let response_id = self.stable(6, &["resp", &start_ms.to_string()]);
        let server = if provider == "anthropic" {
            "api.anthropic.com"
        } else {
            "api.openai.com"
        };
        self.span(
            &format!("chat {model}"),
            CLIENT,
            start_ms,
            dur_ms,
            Some(parent),
            vec![
                ("gen_ai.operation.name", s("chat")),
                ("gen_ai.provider.name", s(provider)),
                ("gen_ai.request.model", s(model)),
                ("gen_ai.response.model", s(model)),
                ("gen_ai.response.id", s(&response_id)),
                ("gen_ai.response.finish_reasons", strs(&[&finish])),
                ("gen_ai.request.temperature", d(0.2)),
                ("gen_ai.request.max_tokens", i(1024)),
                ("gen_ai.request.top_p", d(0.9)),
                ("gen_ai.usage.input_tokens", i(tokens.0)),
                ("gen_ai.usage.output_tokens", i(tokens.1)),
                (
                    "gen_ai.system_instructions",
                    js(&json!([{ "type": "text", "content": system }])),
                ),
                ("gen_ai.input.messages", js(&history)),
                ("gen_ai.output.messages", js(&json!([output]))),
                ("server.address", s(server)),
                ("server.port", i(443)),
            ],
            None,
            events,
            Vec::new(),
        )
    }

    fn search(&mut self, start_ms: u64, parent: &str, docs: &[(&str, f64)], embed_tokens: i64) {
        let ids: Vec<&str> = docs.iter().map(|(id, _)| *id).collect();
        let scores: Vec<f64> = docs.iter().map(|(_, score)| *score).collect();
        let span_id = self.span(
            "query help-center",
            CLIENT,
            start_ms,
            260,
            Some(parent),
            vec![
                ("db.system.name", s("qdrant")),
                ("db.operation.name", s("query")),
                ("db.collection.name", s("help-center")),
                ("db.query.summary", s("vector search top_k=3")),
                ("db.response.returned_rows", i(docs.len() as i64)),
                ("server.address", s("qdrant.internal")),
                ("server.port", i(6333)),
            ],
            None,
            vec![(
                start_ms + 250,
                "retrieved",
                vec![("doc.ids", strs(&ids)), ("doc.scores", doubles(&scores))],
            )],
            Vec::new(),
        );
        self.span(
            "embeddings text-embedding-3-small",
            CLIENT,
            start_ms + 5,
            90,
            Some(&span_id),
            vec![
                ("gen_ai.operation.name", s("embeddings")),
                ("gen_ai.provider.name", s("openai")),
                ("gen_ai.request.model", s("text-embedding-3-small")),
                ("gen_ai.response.model", s("text-embedding-3-small")),
                ("gen_ai.embeddings.dimension.count", i(1536)),
                ("gen_ai.usage.input_tokens", i(embed_tokens)),
                ("server.address", s("api.openai.com")),
                ("server.port", i(443)),
            ],
            None,
            Vec::new(),
            Vec::new(),
        );
    }
}

/// One support-agent run: customer lookup, a planning call that picks a tool,
/// the tool and its HTTP call, an audit-log insert, help-center search, a
/// history read, a moderation check, the answer.
struct Support {
    question: &'static str,
    tool: (&'static str, &'static str),
    args: Value,
    result: Option<Value>,
    docs: &'static [(&'static str, f64)],
    answer: &'static str,
    model: &'static str,
    provider: &'static str,
    tool_error: Option<&'static str>,
    tokens: [(i64, i64); 2],
}

impl Default for Support {
    fn default() -> Self {
        Support {
            question: "",
            tool: ("", ""),
            args: Value::Null,
            result: None,
            docs: &[],
            answer: "",
            model: "claude-sonnet-4-6",
            provider: "anthropic",
            tool_error: None,
            tokens: [(1480, 96), (2350, 210)],
        }
    }
}

fn support(mut t: Trace, c: Support, links: Vec<Value>) -> Trace {
    let (plan_ms, tool_ms) = (1150, if c.tool_error.is_some() { 8000 } else { 480 });
    let end = 200 + plan_ms + tool_ms + 300 + 1900 + 100;
    let failure = c.tool_error.map(|e| Failure {
        kind: "TimeoutError",
        message: e.to_string(),
        stack: format!(
            "Traceback (most recent call last):\n  File \"tools.py\", line 88, in {}\nTimeoutError: {e}",
            c.tool.0
        ),
    });
    let root = t.agent(
        "support-agent",
        end,
        c.question,
        c.answer,
        failure.as_ref(),
        links,
    );
    let user = t.user;
    t.span(
        "GET /v1/customers/{id}",
        CLIENT,
        20,
        150,
        Some(&root),
        vec![
            ("http.request.method", s("GET")),
            (
                "url.full",
                s(&format!("https://api.acme.example/v1/customers/{user}")),
            ),
            ("url.template", s("/v1/customers/{id}")),
            ("http.response.status_code", i(200)),
            ("server.address", s("api.acme.example")),
            ("server.port", i(443)),
        ],
        None,
        Vec::new(),
        Vec::new(),
    );
    let call_id = t.stable(6, &["call", c.tool.0]);
    t.chat(
        200,
        plan_ms,
        &root,
        c.model,
        c.provider,
        SYSTEM,
        json!([text("user", c.question, None)]),
        tool_call(&call_id, c.tool.0, &c.args),
        c.tokens[0],
        vec![(
            1100,
            "gen_ai.choice",
            vec![("index", i(0)), ("finish_reason", s("tool_call"))],
        )],
    );
    let result = match c.tool_error {
        Some(e) => json!({ "error": e }),
        None => c.result.clone().unwrap_or(Value::Null),
    };
    let tool_start = 200 + plan_ms + 20;
    let tool_id = t.span(
        &format!("execute_tool {}", c.tool.0),
        INTERNAL,
        tool_start,
        tool_ms,
        Some(&root),
        vec![
            ("gen_ai.operation.name", s("execute_tool")),
            ("gen_ai.tool.name", s(c.tool.0)),
            ("gen_ai.tool.type", s("function")),
            ("gen_ai.tool.description", s(c.tool.1)),
            ("gen_ai.tool.call.id", s(&call_id)),
            ("gen_ai.tool.call.arguments", js(&c.args)),
            ("gen_ai.tool.call.result", js(&result)),
        ],
        failure.as_ref(),
        Vec::new(),
        Vec::new(),
    );
    let status = if c.tool_error.is_some() { 504 } else { 200 };
    let upstream = (status == 504).then(|| Failure {
        kind: "TimeoutError",
        message: "upstream timed out".into(),
        stack: String::new(),
    });
    t.span(
        &format!("POST /v1/{}", c.tool.0),
        CLIENT,
        tool_start + 5,
        tool_ms - 10,
        Some(&tool_id),
        vec![
            ("http.request.method", s("POST")),
            (
                "url.full",
                s(&format!("https://api.acme.example/v1/{}", c.tool.0)),
            ),
            ("http.response.status_code", i(status)),
            ("server.address", s("api.acme.example")),
            ("server.port", i(443)),
        ],
        upstream.as_ref(),
        Vec::new(),
        Vec::new(),
    );
    if c.tool_error.is_none() {
        t.span(
            "INSERT acme.audit_log",
            CLIENT,
            tool_start + tool_ms - 60,
            40,
            Some(&root),
            vec![
                ("db.system.name", s("postgresql")),
                ("db.namespace", s("acme")),
                ("db.operation.name", s("INSERT")),
                ("db.collection.name", s("audit_log")),
                ("db.query.summary", s("INSERT audit_log")),
                (
                    "db.query.text",
                    s("INSERT INTO audit_log (actor, action, payload) VALUES ($1, $2, $3)"),
                ),
                ("server.address", s("postgres.internal")),
                ("server.port", i(5432)),
            ],
            None,
            Vec::new(),
            Vec::new(),
        );
    }
    let words = c.question.split_whitespace().count() as i64;
    t.search(200 + plan_ms + tool_ms + 30, &root, c.docs, words * 2);
    let history = json!([
        text("user", c.question, None),
        tool_call(&call_id, c.tool.0, &c.args),
        { "role": "tool", "parts": [{ "type": "tool_call_response", "id": call_id, "response": result }] },
    ]);
    t.chat(
        end - 2000,
        1900,
        &root,
        c.model,
        c.provider,
        SYSTEM,
        history,
        text("assistant", c.answer, Some("stop")),
        c.tokens[1],
        Vec::new(),
    );
    // Appended last: span IDs derive from position, so earlier spans keep theirs.
    t.span(
        "SELECT acme.messages",
        CLIENT,
        5,
        12,
        Some(&root),
        vec![
            ("db.system.name", s("postgresql")),
            ("db.namespace", s("acme")),
            ("db.operation.name", s("SELECT")),
            ("db.collection.name", s("messages")),
            ("db.query.summary", s("SELECT messages")),
            (
                "db.query.text",
                s("SELECT role, content FROM messages WHERE conversation_id = $1 ORDER BY created_at"),
            ),
            ("server.address", s("postgres.internal")),
            ("server.port", i(5432)),
        ],
        None,
        Vec::new(),
        Vec::new(),
    );
    t.span(
        "POST /v1/moderations",
        CLIENT,
        end - 2080,
        70,
        Some(&root),
        vec![
            ("http.request.method", s("POST")),
            ("url.full", s("https://api.openai.com/v1/moderations")),
            ("http.response.status_code", i(200)),
            ("server.address", s("api.openai.com")),
            ("server.port", i(443)),
        ],
        None,
        Vec::new(),
        Vec::new(),
    );
    t
}

fn support_traces(seed: &str, now: u64, round: Round) -> Vec<Trace> {
    let t = |m, n, u, s| Trace::new(seed, now, round, m, n, u, s);
    let mut out = vec![
        support(
            t(170, "order-status", "alice", "conv-alice-1"),
            Support {
                question: "Hi, where is my order #1042? It was supposed to arrive yesterday.",
                tool: ("lookup_order", "Look up an order's shipping status"),
                args: json!({"order_id": 1042}),
                result: Some(
                    json!({"order_id": 1042, "status": "in_transit", "carrier": "Acme Freight",
                                "tracking": "AF-0000-1042", "eta": "2026-11-25"}),
                ),
                docs: &[("kb-118", 0.82)],
                answer:
                    "Your order #1042 is in transit with Acme Freight (tracking AF-0000-1042) and is \
                     now expected on November 25. If it hasn't arrived by then, reply here and \
                     I'll open a carrier claim.",
                ..Support::default()
            },
            Vec::new(),
        ),
        support(
            t(165, "change-address", "alice", "conv-alice-1"),
            Support {
                question: "Can you send it to my office instead? 12 Example Way, Suite 300, Sample \
                       City 00000.",
                tool: ("update_shipping_address", "Redirect an in-transit order"),
                args: json!({"order_id": 1042, "address": "12 Example Way, Suite 300, Sample City, ZZ 00000"}),
                result: Some(
                    json!({"updated": true, "carrier_redirect": "requested", "fee_usd": 0}),
                ),
                docs: &[("kb-204", 0.77)],
                answer:
                    "Done: I've asked Acme Freight to redirect order #1042 to 12 Example Way, Suite 300. \
                     Redirects are free and usually add up to one business day.",
                ..Support::default()
            },
            Vec::new(),
        ),
    ];
    let refund = support(
        t(140, "refund", "bob", "conv-bob-1"),
        Support {
            question: "The blender I bought (order #981) arrived broken. I want a refund, not a \
                   replacement.",
            tool: (
                "issue_refund",
                "Refund an order to the original payment method",
            ),
            args: json!({"order_id": 981, "amount_usd": 89.99, "reason": "damaged"}),
            docs: &[("kb-031", 0.91)],
            answer: "I'm sorry, the refund system didn't respond, so I couldn't issue your refund \
                 yet. Nothing was charged or changed. Please try again in a few minutes.",
            model: "gpt-4o",
            provider: "openai",
            tool_error: Some("payment service timeout after 8s"),
            tokens: [(1320, 84), (1980, 120)],
            ..Support::default()
        },
        Vec::new(),
    );
    let retry_link = json!({
        "traceId": refund.trace_id,
        "spanId": refund.spans[0]["spanId"],
        "attributes": attrs(vec![("link.reason", s("retry of failed refund"))]),
    });
    out.push(refund);
    out.extend([
        support(t(132, "refund-retry", "bob", "conv-bob-1"), Support {
            question: "Can you try the refund again?",
            tool: ("issue_refund", "Refund an order to the original payment method"),
            args: json!({"order_id": 981, "amount_usd": 89.99, "reason": "damaged"}),
            result: Some(json!({"refund_id": "rf_7Q2K", "amount_usd": 89.99, "status": "issued",
                                "arrives_in_days": 5})),
            docs: &[("kb-031", 0.91)],
            answer: "Your refund of $89.99 for order #981 is issued (reference rf_7Q2K). It will \
                     reach your card within 5 business days. You don't need to return the blender.",
            model: "gpt-4o",
            provider: "openai",
            tokens: [(1650, 80), (2210, 140)],
            ..Support::default()
        }, vec![retry_link]),
        support(t(110, "plan-question", "carol", "conv-carol-1"), Support {
            question: "Does the Team plan include SSO, and how many seats does it come with?",
            tool: ("get_plan_details", "Return the features and price of a plan"),
            args: json!({"plan": "team"}),
            result: Some(json!({"plan": "team", "seats_included": 10,
                                "sso": "SAML add-on, $4 per seat", "price_usd": 150})),
            docs: &[("kb-310", 0.88), ("kb-311", 0.71)],
            answer: "The Team plan includes 10 seats. SAML SSO is an add-on at $4 per seat per \
                     month; Enterprise includes SSO and SCIM at no extra cost.",
            model: "claude-haiku-4-5",
            tokens: [(1890, 70), (3020, 150)],
            ..Support::default()
        }, Vec::new()),
        support(t(104, "plan-comparison", "carol", "conv-carol-1"), Support {
            question: "We're 14 people. Is Team plus extra seats cheaper than Enterprise?",
            tool: ("quote_price", "Quote a monthly price"),
            args: json!({"plan": "team", "seats": 14, "sso": true}),
            result: Some(json!({"team_monthly_usd": 286, "enterprise_monthly_usd": 400,
                                "currency": "USD"})),
            docs: &[("kb-312", 0.8)],
            answer: "For 14 people with SSO, Team costs $286 per month (10 seats, 4 extra at $20, \
                     and SSO at $4 per seat) versus $400 for Enterprise. Team is cheaper unless \
                     you need SCIM.",
            model: "claude-haiku-4-5",
            tokens: [(2400, 95), (3550, 180)],
            ..Support::default()
        }, Vec::new()),
        support(t(85, "password-reset", "dave", "conv-dave-1"), Support {
            question: "I'm locked out. The reset email never arrives.",
            tool: ("create_support_ticket", "Open a ticket for a human agent"),
            args: json!({"category": "account_access", "priority": "high"}),
            result: Some(json!({"ticket_id": "T-5521", "queue": "identity",
                                "first_response_sla_minutes": 30})),
            docs: &[("kb-055", 0.86)],
            answer: "I've opened ticket T-5521 with our identity team; they respond within 30 \
                     minutes. Meanwhile, check your spam folder and allowlist no-reply@acme.example.",
            model: "gpt-4.1-mini",
            provider: "openai",
            tokens: [(980, 60), (1400, 110)],
            ..Support::default()
        }, Vec::new()),
        support(t(60, "billing-dispute", "erin", "conv-erin-1"), Support {
            question: "We were charged twice on invoice INV-2207 for November. Please fix it.",
            tool: ("issue_credit", "Credit a duplicate invoice charge"),
            args: json!({"invoice_id": "INV-2207", "usd": 1200}),
            result: Some(json!({"credit_id": "cr_88", "status": "applied", "usd": 1200})),
            docs: &[("kb-402", 0.79)],
            answer: "I found the duplicate charge on INV-2207 and issued a credit of $1,200 \
                     (cr_88). It appears on your next invoice; you don't need to do anything.",
            model: "gpt-4o",
            provider: "openai",
            tokens: [(3100, 72), (3400, 260)],
            ..Support::default()
        }, Vec::new()),
        support(t(50, "invoice-download", "erin", "conv-erin-1"), Support {
            question: "Where can I download a PDF of INV-2207 with the credit applied?",
            tool: ("get_invoice_pdf", "Create a download link for an invoice"),
            args: json!({"invoice_id": "INV-2207"}),
            result: Some(json!({"url": "https://billing.acme.example/invoices/INV-2207.pdf",
                                "expires_in_hours": 24})),
            docs: &[("kb-402", 0.84)],
            answer: "Here's a link to INV-2207 with the credit applied, valid for 24 hours: \
                     https://billing.acme.example/invoices/INV-2207.pdf. It's also under \
                     Settings > Billing > History.",
            tokens: [(2050, 66), (2600, 120)],
            ..Support::default()
        }, Vec::new()),
        support(t(30, "shipping-question", "frank", "conv-frank-1"), Support {
            question: "Do you ship to Canada?",
            tool: ("get_shipping_zones", "List countries and delivery times"),
            args: json!({"country": "CA"}),
            result: Some(json!({"country": "CA", "ships": true, "days": "4-7", "duties": "prepaid"})),
            docs: &[("kb-090", 0.93)],
            answer: "Yes, we ship to Canada in 4 to 7 business days, and duties are prepaid.",
            tokens: [(880, 40), (1210, 34)],
            ..Support::default()
        }, Vec::new()),
        support(t(12, "cancel-subscription", "alice", "conv-alice-2"), Support {
            question: "Please cancel my subscription at the end of this billing period.",
            tool: ("schedule_cancellation", "Cancel a subscription at period end"),
            args: json!({"at": "period_end"}),
            result: Some(json!({"scheduled": true, "effective": "2026-12-01", "refund_usd": 0})),
            docs: &[("kb-150", 0.9)],
            answer: "Your subscription ends on December 1, 2026. You keep full access until then \
                     and can undo this any time before that date.",
            ..Support::default()
        }, Vec::new()),
    ]);
    out
}

fn docs_traces(seed: &str, now: u64, round: Round) -> Vec<Trace> {
    [
        (
            40,
            "docs-s3-question",
            "How do I write traces to S3 instead of the local disk?",
            "Start with --storage-path s3://bucket/prefix and provide AWS credentials \
             through the standard SDK variables or an IAM role.",
            95,
        ),
        (
            36,
            "docs-query-example",
            "Show a Python snippet that queries the traces table.",
            "Use adbc_driver_flightsql: connect to grpc://127.0.0.1:8815, then run SELECT \
             statements on the traces table.",
            160,
        ),
    ]
    .into_iter()
    .map(|(minutes, name, q, a, out_tokens)| {
        let mut t = Trace::new(seed, now, round, minutes, name, "grace", "conv-grace-1");
        let root = t.agent("docs-assistant", 3000, q, a, None, Vec::new());
        t.search(
            20,
            &root,
            &[("docs/configurations.md", 0.9), ("README.md", 0.86)],
            14,
        );
        t.chat(
            320,
            2600,
            &root,
            "gpt-4.1-mini",
            "openai",
            "You answer questions about SpurDB docs.",
            json!([text("user", q, None)]),
            text("assistant", a, Some("stop")),
            (1900, out_tokens),
            Vec::new(),
        );
        t
    })
    .collect()
}

fn resource_spans(
    service: &str,
    version: &str,
    language: &str,
    sdk_version: &str,
    scope: (&str, &str, &str, &str),
    traces: &[Trace],
) -> Value {
    json!({
        "resource": { "attributes": attrs(vec![
            ("service.name", s(service)),
            ("service.version", s(version)),
            ("service.namespace", s("acme")),
            ("deployment.environment.name", s("production")),
            ("telemetry.sdk.name", s("opentelemetry")),
            ("telemetry.sdk.language", s(language)),
            ("telemetry.sdk.version", s(sdk_version)),
            ("host.name", s("agent-7f9c")),
            ("cloud.provider", s("aws")),
            ("cloud.region", s("us-west-2")),
        ]) },
        "schemaUrl": SCHEMA,
        "scopeSpans": [{
            "scope": { "name": scope.0, "version": scope.1, "attributes": attrs(vec![
                ("acme.team", s(scope.2)),
                ("acme.agent.framework", s(scope.3)),
            ]) },
            "schemaUrl": SCHEMA,
            "spans": traces.iter().flat_map(|t| t.spans.iter().cloned()).collect::<Vec<_>>(),
        }],
    })
}

fn rounds(num_traces: usize) -> usize {
    num_traces.div_ceil(SCENARIOS)
}

/// One export body holding rounds `range` of a `num_traces` sample.
fn sample(seed: &str, num_traces: usize, now: u64, range: std::ops::Range<usize>) -> Sample {
    let step = SPREAD_MINUTES / rounds(num_traces) as u64;
    let (mut support, mut docs) = (Vec::new(), Vec::new());
    for index in range {
        let round = Round {
            index,
            minutes_back: index as u64 * step,
        };
        let mut keep = num_traces.saturating_sub(index * SCENARIOS).min(SCENARIOS);
        for (all, out) in [
            (support_traces(seed, now, round), &mut support),
            (docs_traces(seed, now, round), &mut docs),
        ] {
            let n = keep.min(all.len());
            out.extend(all.into_iter().take(n));
            keep -= n;
        }
    }
    let body = json!({ "resourceSpans": [
        resource_spans("acme-support-agent", "7.3.0", "python", "1.38.0",
                       ("acme.support_agent", "0.9.3", "support", "custom"), &support),
        resource_spans("acme-docs-assistant", "2.1.0", "nodejs", "2.2.0",
                       ("@acme/docs-assistant", "2.1.0", "docs", "langgraph"), &docs),
    ] });
    Sample {
        traces: support.len() + docs.len(),
        spans: support.iter().chain(&docs).map(|t| t.spans.len()).sum(),
        body,
    }
}

/// The whole `num_traces` sample for `seed` as one body, timed relative to `now_unix_nano`.
#[cfg(any(test, feature = "test-util"))]
pub fn build(seed: &str, num_traces: usize, now_unix_nano: u64) -> Sample {
    sample(seed, num_traces, now_unix_nano, 0..rounds(num_traces))
}

/// POSTs the sample to a running writer as OTLP/JSON, about 100 traces per request.
pub async fn send(url: &str, seed: &str, num_traces: usize) -> Result<Written, String> {
    if !(1..=MAX_TRACES).contains(&num_traces) {
        return Err(format!("--num-traces must be between 1 and {MAX_TRACES}"));
    }
    let now = chrono::Utc::now()
        .timestamp_nanos_opt()
        .ok_or("system clock out of range")? as u64;
    let endpoint = format!("{}/v1/traces", url.trim_end_matches('/'));
    let client = reqwest::Client::new();
    let mut written = Written {
        traces: 0,
        spans: 0,
    };
    let total = rounds(num_traces);
    for start in (0..total).step_by(ROUNDS_PER_REQUEST) {
        let batch = sample(
            seed,
            num_traces,
            now,
            start..total.min(start + ROUNDS_PER_REQUEST),
        );
        post(&client, url, &endpoint, &batch.body)
            .await
            .map_err(|e| match written.traces {
                0 => e,
                n => format!("wrote {n} of {num_traces} traces, then: {e}"),
            })?;
        written.traces += batch.traces;
        written.spans += batch.spans;
    }
    Ok(written)
}

async fn post(
    client: &reqwest::Client,
    url: &str,
    endpoint: &str,
    body: &Value,
) -> Result<(), String> {
    let response = client
        .post(endpoint)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body.to_string())
        .timeout(std::time::Duration::from_secs(30))
        .send()
        .await
        .map_err(|e| {
            if e.is_connect() || e.is_timeout() {
                format!(
                    "could not reach a SpurDB writer at {url}; start the server first with `spurdb start-server` \
                     (Quickstart step 2), or pass --url"
                )
            } else {
                format!("write to {endpoint} failed: {e}")
            }
        })?;
    let status = response.status();
    let reply = response.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(format!(
            "write failed: HTTP {status} {}",
            reply.chars().take(500).collect::<String>()
        ));
    }
    if reply.contains("\"rejectedSpans\"") {
        return Err(format!(
            "partially rejected: {}",
            reply.chars().take(500).collect::<String>()
        ));
    }
    Ok(())
}

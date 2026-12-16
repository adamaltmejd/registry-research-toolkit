//! The error catalog (`conformance/api/errors.toml`): one enum, one row per code.
//! `tests/api_spec.rs` keeps it equal to the TOML.

use serde::Serialize;
use serde_json::{Map, Value};
use utoipa::ToSchema;

macro_rules! codes {
    ($($variant:ident $name:literal $class:literal $status:literal $exit:literal
       [$($field:literal),*] $remediation:literal;)*) => {
        /// A stable error code.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum Code { $($variant),* }

        impl Code {
            pub const ALL: &[Code] = &[$(Code::$variant),*];

            /// The code's row: name, class, HTTP status and process exit status (0 when
            /// the code has none), `fields` keys and remediation.
            #[must_use]
            pub fn spec(self) -> Spec {
                match self {
                    $(Code::$variant => Spec {
                        name: $name,
                        class: $class,
                        status: $status,
                        exit: $exit,
                        fields: &[$($field),*],
                        remediation: $remediation,
                    }),*
                }
            }
        }
    };
}

pub struct Spec {
    pub name: &'static str,
    pub class: &'static str,
    pub status: u16,
    pub exit: i32,
    pub fields: &'static [&'static str],
    pub remediation: &'static str,
}

codes! {
    InvalidParameter "invalid_parameter" "usage" 422 0 ["parameter"]
        "Correct the named parameter; see /openapi.json for the accepted parameters.";
    InvalidRef "invalid_ref" "usage" 422 0 ["ref"]
        "Pass an FQID or a name of a kind this operation takes (case-insensitive; a slug \
         only where it is also the name).";
    InvalidPeriod "invalid_period" "usage" 422 0 ["parameter"]
        "Use the period grammar, for example 2019, 2015..2019 or 2019-03.";
    InvalidCursor "invalid_cursor" "usage" 422 0 []
        "Pass a next_cursor from the same request, or restart without cursor.";
    ProjectInvalid "project_invalid" "usage" 422 0 ["issues"]
        "Fix the listed issues; validate reports them.";
    ProjectUnnamed "project_unnamed" "usage" 422 0 []
        "Give the project a name; the order file records it.";
    OrderManualOnly "order_manual_only" "usage" 422 0 []
        "Every column is entered by hand, so the runner has nothing to extract; send the \
         order's `manual` list to the data manager.";
    HoldingsUnavailable "holdings_unavailable" "usage" 400 0 []
        "This server has no data holder's tables; use `order`, or the holder's own server.";
    NotFound "not_found" "not_found" 404 0 ["ref"]
        "Search for the entity and use its FQID.";
    RetiredRef "retired_ref" "not_found" 404 0 ["ref", "kind", "retired_in", "reason"]
        "The id was retired and is not redirected; search for the entity that holds its data now.";
    TableIsRegister "table_is_register" "usage" 422 0 ["ref", "tables"]
        "Pass one of the listed table ids.";
    DocsUnavailable "docs_unavailable" "not_found" 404 0 []
        "This catalog has no documents.";
    AmbiguousRef "ambiguous_ref" "conflict" 409 0 ["ref", "candidates"]
        "Repeat the call with one of the candidates' FQIDs.";
    StaleCursor "stale_cursor" "conflict" 409 0 ["generation"]
        "The catalog changed; restart without cursor.";
    OrderBlocked "order_blocked" "order_blocked" 422 0 ["findings"]
        "Resolve the listed findings and order again.";
    CatalogUnavailable "catalog_unavailable" "unavailable" 503 0 []
        "Retry later; the catalog file could not be read.";
    InternalError "internal_error" "internal" 500 0 []
        "Report the request; this is a defect.";
    MalformedRequest "malformed_request" "usage" 400 0 []
        "Send one UTF-8 JSON object without a byte-order mark or duplicate keys.";
    PayloadTooLarge "payload_too_large" "limit" 413 0 ["limit_bytes"]
        "Send a smaller body.";
    RateLimited "rate_limited" "limit" 429 0 ["retry_after_seconds"]
        "Wait the given number of seconds and retry.";
    FeedbackLimit "feedback_limit" "limit" 429 0 []
        "Today's feedback notes are used up; file an issue at \
         https://github.com/adamaltmejd/registry-research-toolkit/issues instead, or try \
         again tomorrow (UTC).";
    EdgeTokenRequired "edge_token_required" "forbidden" 403 0 []
        "Reach this server through its public host; the origin answers only its edge.";
    DbNotFound "db_not_found" "unavailable" 0 10 []
        "Pass --db with the directory that holds reg_meta.db.";
    SchemaIncompatible "schema_incompatible" "unavailable" 0 10 ["schema_version", "supported"]
        "Install a catalog with a supported schema version.";
}

/// The error document `{code, class, message, remediation, fields}`.
#[derive(Debug, Serialize, ToSchema)]
pub struct Error {
    #[serde(skip)]
    kind: Code,
    code: &'static str,
    class: &'static str,
    message: String,
    remediation: &'static str,
    #[schema(value_type = Object)]
    fields: Map<String, Value>,
}

impl Error {
    /// An error whose `fields` pairs the code's field names with `values`, in order.
    ///
    /// # Panics
    ///
    /// When `values` does not have one value per field name (a defect).
    #[must_use]
    pub fn new(kind: Code, message: impl Into<String>, values: Vec<Value>) -> Self {
        let spec = kind.spec();
        assert_eq!(spec.fields.len(), values.len(), "{} fields", spec.name);
        Self {
            kind,
            code: spec.name,
            class: spec.class,
            message: message.into(),
            remediation: spec.remediation,
            fields: spec
                .fields
                .iter()
                .map(|f| (*f).to_owned())
                .zip(values)
                .collect(),
        }
    }

    /// `invalid_ref` for `value`, a ref (or a table or tag ref) the operation cannot take.
    #[must_use]
    pub fn invalid_ref(value: &str, message: impl Into<String>) -> Self {
        Self::new(Code::InvalidRef, message, vec![value.into()])
    }

    /// `not_found` for `value`, a ref that names nothing the server serves.
    #[must_use]
    pub fn not_found(value: &str) -> Self {
        Self::new(
            Code::NotFound,
            format!("Nothing is named {value:?}."),
            vec![value.into()],
        )
    }

    /// `internal_error`: a defect, never the caller's input.
    #[must_use]
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(Code::InternalError, message, vec![])
    }

    #[must_use]
    pub fn invalid_parameter(name: &str) -> Self {
        Self::new(
            Code::InvalidParameter,
            format!("Invalid parameter {name:?}."),
            vec![name.into()],
        )
    }

    /// The error's code.
    #[must_use]
    pub fn kind(&self) -> Code {
        self.kind
    }

    /// The HTTP status (500 for a code without one).
    #[must_use]
    pub fn status(&self) -> u16 {
        match self.kind.spec().status {
            0 => 500,
            status => status,
        }
    }

    /// The process exit status; a bad argument (a code without one) exits 2.
    #[must_use]
    pub fn exit(&self) -> i32 {
        match self.kind.spec().exit {
            0 => 2,
            exit => exit,
        }
    }
}

impl From<rusqlite::Error> for Error {
    fn from(err: rusqlite::Error) -> Self {
        Self::internal(format!("Catalog query failed: {err}"))
    }
}

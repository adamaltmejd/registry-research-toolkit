//! The runner's HTTP client, for the commands that run in the box or on the laptop
//! (`submit`, later `wait`): plain HTTP to a local TCP address that a forward
//! carries to the runner's socket.
//!
//! The address is `$REG_RUN_URL` (in the box, the agent route's; on the laptop,
//! `reg-run connect`'s port). `$REG_RUN_TOKEN_FILE`, set only on the laptop, names
//! the human socket's token; the box never holds it.

use std::time::Duration;

use serde_json::Value;

pub struct Client {
    agent: ureq::Agent,
    url: String,
    token: Option<String>,
}

impl Client {
    /// The client `$REG_RUN_URL` and `$REG_RUN_TOKEN_FILE` describe.
    ///
    /// # Errors
    /// When the address is unset, or the token file cannot be read.
    pub fn from_env() -> Result<Client, String> {
        let url = std::env::var("REG_RUN_URL")
            .ok()
            .filter(|u| !u.is_empty())
            .ok_or("REG_RUN_URL is not set: the runner's address, such as http://127.0.0.1:7650")?;
        let token = match std::env::var_os("REG_RUN_TOKEN_FILE").filter(|f| !f.is_empty()) {
            Some(file) => Some(
                std::fs::read_to_string(&file)
                    .map_err(|e| format!("REG_RUN_TOKEN_FILE: {e}"))?
                    .trim()
                    .to_owned(),
            ),
            None => None,
        };
        // The token goes only to a loopback forward, in the clear over HTTP.
        let loopback = url.parse::<ureq::http::Uri>().is_ok_and(|u| {
            u.scheme_str() == Some("http")
                && matches!(u.host(), Some("127.0.0.1" | "localhost" | "[::1]" | "::1"))
        });
        if token.is_some() && !loopback {
            return Err(
                "REG_RUN_URL must be a loopback http address when REG_RUN_TOKEN_FILE is set".into(),
            );
        }
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(0)
            // A loopback forward, never a proxy from the environment.
            .proxy(None)
            .timeout_global(Some(Duration::from_secs(120)))
            .build()
            .into();
        Ok(Client {
            agent,
            url: url.trim_end_matches('/').to_owned(),
            token,
        })
    }

    /// `POST` of `body` as JSON: the status code and the JSON answer (`null` when
    /// there is none).
    ///
    /// # Errors
    /// When the runner cannot be reached.
    pub fn post(&self, path: &str, body: &Value) -> Result<(u16, Value), String> {
        let mut request = self
            .agent
            .post(format!("{}{path}", self.url))
            .header("content-type", "application/json");
        if let Some(token) = &self.token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        self.answer(request.send(body.to_string()))
    }

    fn answer(
        &self,
        response: Result<ureq::http::Response<ureq::Body>, ureq::Error>,
    ) -> Result<(u16, Value), String> {
        let unreachable = |e: ureq::Error| format!("the runner at {}: {e}", self.url);
        let mut response = response.map_err(unreachable)?;
        let status = response.status().as_u16();
        let text = response.body_mut().read_to_string().map_err(unreachable)?;
        Ok((status, serde_json::from_str(&text).unwrap_or(Value::Null)))
    }
}

/// `reg-run submit <project> <ref> <job>`: the run id on stdout, or the runner's
/// refusal code on stderr.
///
/// # Errors
/// The refusal or the transport failure, for stderr.
pub fn submit(project: &str, branch: &str, job: &str) -> Result<u64, String> {
    let client = Client::from_env()?;
    let body = serde_json::json!({ "project": project, "ref": branch, "job": job });
    let (status, reply) = client.post("/runs", &body)?;
    match (status, reply["id"].as_u64()) {
        (200, Some(id)) => Ok(id),
        _ => Err(format!(
            "refused: {}",
            reply["error"].as_str().unwrap_or("runner_error")
        )),
    }
}

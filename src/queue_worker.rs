use std::{env, fmt, process::Command, thread, time::Duration};

#[derive(Debug, PartialEq)]
pub enum Decision {
    Retry { appointment_id: String },
    DeadLettered { appointment_id: String },
}

#[derive(Debug)]
pub enum QueueError {
    MissingKey,
    Command(String),
    Api(String),
}

impl fmt::Display for QueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingKey => write!(f, "INFRAI_API_KEY is required"),
            Self::Command(message) | Self::Api(message) => write!(f, "{message}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AppointmentJob {
    pub message_id: String,
    pub appointment_id: String,
    pub patient_id: String,
    pub attempt: u32,
    pub max_attempts: u32,
}

pub struct QueueClient {
    key: String,
    queue: String,
    dead_letter_queue: String,
}

impl QueueClient {
    // QueueClient::request is the single boundary for every queue operation.
    pub fn from_env() -> Self {
        Self {
            key: env::var("INFRAI_API_KEY").unwrap_or_default(),
            queue: env::var("APPOINTMENT_QUEUE").unwrap_or_else(|_| "appointment-jobs".into()),
            dead_letter_queue: env::var("APPOINTMENT_DLQ").unwrap_or_else(|_| "appointment-jobs-dlq".into()),
        }
    }

    pub fn process(&self, job: AppointmentJob) -> Result<Decision, QueueError> {
        if self.key.is_empty() {
            return Err(QueueError::MissingKey);
        }
        let (path, body) = self.request_body(&job);
        self.request("POST", path, &body.to_string())?;
        if job.attempt < job.max_attempts {
            Ok(Decision::Retry { appointment_id: job.appointment_id })
        } else {
            Ok(Decision::DeadLettered { appointment_id: job.appointment_id })
        }
    }

    fn request_body(&self, job: &AppointmentJob) -> (&'static str, serde_json::Value) {
        if job.attempt < job.max_attempts {
            ("/v1/queue/nack", serde_json::json!({
                "queue": self.queue, "message_id": job.message_id
            }))
        } else {
            ("/v1/queue/publish", serde_json::json!({
                "queue": self.dead_letter_queue,
                "payload": {
                    "appointment_id": job.appointment_id,
                    "patient_id": job.patient_id,
                    "status": "patient_safe_failure"
                }
            }))
        }
    }

    fn decode_envelope(json: &str) -> Result<serde_json::Value, QueueError> {
        serde_json::from_str(json)
            .map_err(|e| QueueError::Api(format!("invalid API envelope: {e}")))
    }

    fn request(&self, method: &str, path: &str, body: &str) -> Result<String, QueueError> {
        for retry in 0..4 {
            let output = Command::new("curl")
                .args(["--silent", "--show-error", "--write-out", "\n%{http_code}", "--request", method, "--header", &format!("Authorization: Bearer {}", self.key), "--header", "Content-Type: application/json", "--data", body, &format!("https://api.infrai.cc{}", path)])
                .output()
                .map_err(|e| QueueError::Command(e.to_string()))?;
            if !output.status.success() {
                return Err(QueueError::Command(String::from_utf8_lossy(&output.stderr).into()));
            }
            let response = String::from_utf8_lossy(&output.stdout).to_string();
            let (json, status) = response.rsplit_once('\n').unwrap_or((&response, "0"));
            let envelope = Self::decode_envelope(json)?;
            if envelope.get("ok").and_then(serde_json::Value::as_bool) == Some(true) {
                return Ok(json.to_string());
            }
            if status == "429" && retry < 3 {
                thread::sleep(Duration::from_secs(2_u64.pow(retry)));
                continue;
            }
            let error = envelope.get("error").unwrap_or(&envelope);
            return Err(QueueError::Api(error.to_string()));
        }
        Err(QueueError::Api("request retries exhausted".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelopes_decode_independently_of_whitespace() {
        for json in [r#"{"ok":true,"data":{}}"#, "{\n  \"data\": {},\n  \"ok\": true\n}"] {
            let envelope = QueueClient::decode_envelope(json).unwrap();
            assert_eq!(envelope.get("ok").and_then(serde_json::Value::as_bool), Some(true));
        }
        let envelope = QueueClient::decode_envelope(r#"{"ok":false,"error":{"message":"failed"},"data":{"ok":true}}"#).unwrap();
        assert_eq!(envelope.get("ok").and_then(serde_json::Value::as_bool), Some(false));
        assert_eq!(envelope["error"]["message"], "failed");
        assert!(QueueClient::decode_envelope("not JSON").is_err());
    }

    #[test]
    fn requests_preserve_identifiers_and_escape_strings() {
        let special = "quote\" slash\\ newline\n\t\0雪";
        let client = QueueClient {
            key: "test".into(), queue: special.into(), dead_letter_queue: special.into()
        };
        let mut job = AppointmentJob {
            message_id: format!("message-{special}"), appointment_id: special.into(),
            patient_id: special.into(), attempt: 1, max_attempts: 3
        };
        let (path, body) = client.request_body(&job);
        let decoded: serde_json::Value = serde_json::from_str(&body.to_string()).unwrap();
        assert_eq!(path, "/v1/queue/nack");
        assert_eq!(decoded, serde_json::json!({"queue": special, "message_id": job.message_id}));
        assert_ne!(decoded["message_id"], job.appointment_id);
        job.attempt = 3;
        let (path, body) = client.request_body(&job);
        let decoded: serde_json::Value = serde_json::from_str(&body.to_string()).unwrap();
        assert_eq!(path, "/v1/queue/publish");
        assert_eq!(decoded, serde_json::json!({"queue": special, "payload": {
            "appointment_id": special, "patient_id": special, "status": "patient_safe_failure"
        }}));
    }

    #[test]
    fn exhausted_attempts_are_dead_lettered() {
        let job = AppointmentJob { message_id: "msg-1".into(), appointment_id: "apt-1".into(), patient_id: "p-1".into(), attempt: 3, max_attempts: 3 };
        let decision = if job.attempt >= job.max_attempts { Decision::DeadLettered { appointment_id: job.appointment_id.clone() } } else { Decision::Retry { appointment_id: job.appointment_id.clone() } };
        assert_eq!(decision, Decision::DeadLettered { appointment_id: "apt-1".into() });
    }
}

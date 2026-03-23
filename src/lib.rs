use anyhow::Ok;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use spin_sdk::{
    http::{HeaderValue, IntoResponse, Method, Request, Response},
    http_component, variables,
};
use std::{collections::HashMap, result::Result::Ok as stdOk};

#[derive(Deserialize)]
struct AccessValidation {
    _access_validation: bool,
}

#[derive(Deserialize, Serialize, Debug)]
struct Timestamp {
    #[serde(alias = "reqTimeSec")]
    time_float: Option<String>,

    #[serde(alias = "timeStamp")]
    time_int: Option<String>,

    #[serde(alias = "time")]
    time_millis: Option<String>,

    #[serde(flatten)]
    rest: HashMap<String, Value>,
}

#[derive(Serialize, Debug)]
struct Ingest {
    streams: Vec<Stream>,
}

#[derive(Serialize, Debug)]
struct Stream {
    stream: HashMap<String, String>,
    values: Vec<Vec<String>>,
}

impl Timestamp {
    fn data(&self) -> Option<String> {
        if let Some(float) = &self.time_float {
            let (s, m) = float.split_once('.')?;

            return Some(format!("{}{:0<9}", s, m));
        }

        if let Some(millis) = &self.time_millis
            && millis.chars().all(|c| c.is_ascii_digit())
        {
            let mut nanos = String::from(millis);
            nanos.push_str("0".repeat(6).as_str());

            return Some(nanos);
        }

        if let Some(seconds) = &self.time_int
            && seconds.chars().all(|c| c.is_ascii_digit())
        {
            let mut nanos = String::from(seconds);
            nanos.push_str("0".repeat(9).as_str());

            return Some(nanos);
        }

        None
    }
}

impl Ingest {
    fn new(stream: Stream) -> Self {
        Self {
            streams: vec![stream],
        }
    }
}

impl Stream {
    fn new(name: impl ToString) -> Self {
        let mut map = HashMap::new();
        map.insert("name".to_string(), name.to_string());

        Self {
            stream: map,
            values: vec![],
        }
    }

    fn add(&mut self, data: Vec<String>) {
        self.values.push(data);
    }
}

async fn handle(req: Request) -> anyhow::Result<Response> {
    // Get request Body
    let body = req.body();

    // If this is a access validation request just return
    if serde_json::from_slice::<AccessValidation>(body).is_ok() {
        return Ok(Response::new(200, ""));
    }

    // We'll use the last path component as our Loki stream name
    let name = req
        .path()
        .split("/")
        .filter(|p| !p.is_empty())
        .last()
        .unwrap_or("datastream");

    // Handle POST request including logs
    logs(body, name, req.headers())
        .await
        .map(|r| r.into_response())
}

async fn logs(
    payload: &[u8],
    id: &str,
    headers: impl Iterator<Item = (&str, &HeaderValue)>,
) -> anyhow::Result<impl IntoResponse> {
    // We'll get NDJSON, so we split by newlines
    let lines = payload.split(|&b| b == b'\n');

    // Create a new Loki Stream
    let mut stream = Stream::new(id);

    // Iterate over lines
    for line in lines {
        // Deserialize so we get a timestamp
        let stdOk(data) = serde_json::from_slice::<Timestamp>(line) else {
            continue;
        };

        let Some(time) = data.data() else {
            continue;
        };

        // Get a string from the rest
        let stdOk(data) = std::str::from_utf8(line) else {
            continue;
        };

        // Add everything to our stream
        stream.add(vec![time.to_string(), data.to_string()]);
    }

    // Ingest to loki
    ingest(Ingest::new(stream), headers).await
}

async fn ingest(
    ingest: Ingest,
    headers: impl Iterator<Item = (&str, &HeaderValue)>,
) -> anyhow::Result<impl IntoResponse> {
    // Build Loki request body
    let body = serde_json::to_string(&ingest)?;

    // Build Loki request
    let mut request = Request::new(Method::Post, variables::get("loki_url")?);

    // Copy request headers
    headers
        .filter_map(|(name, value)| {
            if !name.starts_with("x-") {
                return None;
            }
            Some((name, value.as_str()?))
        })
        .for_each(|(name, value)| request.set_header(name, value));

    request.set_header("content-type", "application/json");
    *request.body_mut() = body.as_bytes().to_vec();

    // Return Loki response
    let response: Response = spin_sdk::http::send(request).await?;
    Ok(response)
}

#[http_component]
async fn entrypoint(req: Request) -> anyhow::Result<Response> {
    // We are only operating on POSTs
    if req.method() != &Method::Post {
        return Ok(Response::new(403, ""));
    }

    // Handle request
    handle(req).await
}

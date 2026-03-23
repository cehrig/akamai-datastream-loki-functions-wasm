# Akamai Datastream 2 to Loki

Akamai Datastream allows us to push JSON structured-logs in NDJSON format from a 
Delivery Config, Edge DNS, Edgeworker or Global Traffic Manager to an arbitrary HTTP
endpoint.

This repo implements a small proxy layer
- receiving requests from Datastream
- making sure timestamps are in nanoseconds
- ingesting data to Loki

This program is intented to run on Akamai Functions

## Setup

Make sure your Akamai Function Development Environment is set up or follow 
https://spinframework.dev/v3/install

Deploy the Akamai Function specifying the `loki_host` variable which is your Loki's
FQDN. Optionally specify `loki_path`. This one defaults to `/loki/api/v1/push`.

```
$ spin build && spin up --variable loki_host=https://<Loki Host>
```

After Deployment, configure your Datastream job following
https://techdocs.akamai.com/datastream2/docs/stream-custom-https

## Ingest with label
The Function listens on any URL path.
The last path component will be mapped to a Loki label called `name`.

## Forwarded Headers
Incoming request headers prefixed with `x-` are forwarded as-is to Loki.

module github.com/lesomnus/shale

go 1.27.1

tool (
	github.com/lesomnus/payday/cmd/pd
	github.com/lesomnus/payday/cmd/protoc-gen-pd
	github.com/protobuf-orm/ent/cmd/ent
	github.com/protobuf-orm/protobuf-merge
	github.com/protobuf-orm/protoc-gen-orm-ent
	github.com/protobuf-orm/protoc-gen-orm-go
	github.com/protobuf-orm/protoc-gen-orm-service
	github.com/protobuf-orm/protoc-gen-orm-ts
	google.golang.org/grpc/cmd/protoc-gen-go-grpc
	google.golang.org/protobuf/cmd/protoc-gen-go
)

require (
	github.com/cespare/xxhash/v2 v2.3.0
	github.com/coreos/go-oidc/v3 v3.21.0
	github.com/gofrs/flock v0.13.0
	github.com/jackc/pgx/v5 v5.10.0
	github.com/lesomnus/grpc-dgram v0.0.0-20261225001705-011355bfb7cf
	github.com/lesomnus/mkot v0.0.0-20261206202930-9b30897e7a7a
	github.com/lesomnus/mkot/otlp v0.0.0-20261216151957-49154bad5785
	github.com/lesomnus/mkot/pretty v0.0.0-20261013182918-46d8b05a79b3
	github.com/lesomnus/otx v0.0.0-20261017184159-4cba7a26b155
	github.com/lesomnus/payday v0.3.0
	github.com/lesomnus/protobuf-patch v0.1.0
	github.com/lesomnus/roster v0.3.0
	github.com/lesomnus/sqlite3-wasm v0.0.0-20260726134538-bebcaebf933e
	github.com/lesomnus/xli v0.0.0-20261009121920-4ce270c7448c
	github.com/lesomnus/xli/cfg v0.1.4-0.20261123042429-3e6291b33598
	github.com/lesomnus/z v0.0.0-20260907061127-c3858eb05878
	github.com/miekg/dns v1.1.74
	github.com/ncruces/go-sqlite3 v0.39.0
	github.com/pion/interceptor v0.1.53
	github.com/pion/rtcp v1.2.21
	github.com/pion/rtp v1.10.6
	github.com/pion/webrtc/v4 v4.2.30
	github.com/protobuf-orm/ent v0.0.0-20261203085750-c79547f25d0a
	github.com/protobuf-orm/protobuf-orm v0.0.0-20261202191731-2dc3819c8430
	github.com/protobuf-orm/protoc-gen-orm-ent/runtime v0.0.0-20261214031950-348288ed9ecf
	github.com/quic-go/quic-go v0.66.0
	github.com/stretchr/testify v1.12.1
	go.opentelemetry.io/otel v1.48.0
	go.opentelemetry.io/otel/log v1.48.0
	go.opentelemetry.io/otel/metric v1.48.0
	go.opentelemetry.io/otel/sdk/log v1.48.0
	go.opentelemetry.io/otel/sdk/metric v1.48.0
	go.yaml.in/yaml/v3 v3.0.6
	golang.org/x/net v0.65.0
	golang.org/x/oauth2 v0.38.0
	golang.org/x/sync v0.25.0
	golang.org/x/sys v0.51.0
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261208174415-ec42e8b014cb
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
)

require (
	ariga.io/atlas v1.3.0 // indirect
	connectrpc.com/connect/v2 v2.0.0 // indirect
	connectrpc.com/cors v0.1.0 // indirect
	connectrpc.com/vanguard v0.6.0 // indirect
	filippo.io/age v1.3.2 // indirect
	filippo.io/hpke v0.4.0 // indirect
	github.com/agext/levenshtein v1.2.3 // indirect
	github.com/apparentlymart/go-textseg/v15 v15.0.0 // indirect
	github.com/apparentlymart/go-textseg/v17 v17.0.1 // indirect
	github.com/bmatcuk/doublestar v1.3.4 // indirect
	github.com/bufbuild/protocompile v0.14.2-0.20260716165721-bb5762d29672 // indirect
	github.com/cenkalti/backoff/v7 v7.0.3 // indirect
	github.com/deepteams/webp v1.2.9 // indirect
	github.com/ettle/strcase v0.2.0 // indirect
	github.com/fatih/color v1.19.0 // indirect
	github.com/fxamacker/cbor/v2 v2.10.0 // indirect
	github.com/go-asn1-ber/asn1-ber v1.5.8 // indirect
	github.com/go-jose/go-jose/v4 v4.1.9 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/go-openapi/inflect v1.0.0 // indirect
	github.com/go-viper/mapstructure/v2 v2.5.0 // indirect
	github.com/go-webauthn/webauthn v0.18.2 // indirect
	github.com/go-webauthn/x v0.3.1 // indirect
	github.com/goccy/go-yaml v1.19.2 // indirect
	github.com/golang-jwt/jwt/v5 v5.3.1 // indirect
	github.com/google/go-cmp v0.7.0 // indirect
	github.com/google/go-tpm v0.9.8 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.34.0 // indirect
	github.com/hashicorp/hcl/v2 v2.24.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	github.com/lesomnus/flob v0.0.0-20261223155031-1de316a62b34 // indirect
	github.com/lesomnus/mkot/mkotx v0.0.0-20261013182918-46d8b05a79b3 // indirect
	github.com/lesomnus/otx/otxgrpc v0.0.0-20261017184159-4cba7a26b155 // indirect
	github.com/mattn/go-colorable v0.1.15 // indirect
	github.com/mattn/go-isatty v0.0.23 // indirect
	github.com/mitchellh/go-wordwrap v1.0.1 // indirect
	github.com/ncruces/go-sqlite3-wasm/v6 v6.8.35500 // indirect
	github.com/ncruces/julianday v1.0.0 // indirect
	github.com/opencontainers/go-digest v1.0.0 // indirect
	github.com/petermattis/goid v0.0.0-20260716134002-a9b348f0a2b9 // indirect
	github.com/philhofer/fwd v1.2.0 // indirect
	github.com/pion/datachannel v1.6.4 // indirect
	github.com/pion/dtls/v3 v3.1.16 // indirect
	github.com/pion/ice/v4 v4.4.10 // indirect
	github.com/pion/logging v0.2.4 // indirect
	github.com/pion/mdns/v2 v2.2.2 // indirect
	github.com/pion/randutil v0.1.0 // indirect
	github.com/pion/sctp v1.12.3 // indirect
	github.com/pion/sdp/v3 v3.0.20 // indirect
	github.com/pion/srtp/v3 v3.1.3 // indirect
	github.com/pion/stun/v4 v4.0.1 // indirect
	github.com/pion/transport/v5 v5.1.7 // indirect
	github.com/pion/turn/v5 v5.1.4 // indirect
	github.com/protobuf-orm/protobuf-merge v0.0.0-20261125032619-9acf880182c7 // indirect
	github.com/protobuf-orm/protoc-gen-orm-ent v0.0.0-20261214031950-348288ed9ecf // indirect
	github.com/protobuf-orm/protoc-gen-orm-go v0.0.0-20261202191629-165acd237828 // indirect
	github.com/protobuf-orm/protoc-gen-orm-service v0.0.0-20261203111537-fbd22dfecfd7 // indirect
	github.com/protobuf-orm/protoc-gen-orm-ts v0.0.0-20261229223955-a497293a0118 // indirect
	github.com/quic-go/qpack v0.6.0 // indirect
	github.com/rivo/uniseg v0.4.7 // indirect
	github.com/tidwall/btree v1.8.1 // indirect
	github.com/tinylib/msgp v1.6.4 // indirect
	github.com/wlynxg/anet v0.0.5 // indirect
	github.com/x448/float16 v0.8.4 // indirect
	github.com/zclconf/go-cty v1.19.0 // indirect
	github.com/zclconf/go-cty-yaml v1.2.0 // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/contrib/bridges/otelslog v0.21.1 // indirect
	go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc v0.73.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc v0.24.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp v0.24.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/stdout/stdoutlog v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/stdout/stdoutmetric v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/stdout/stdouttrace v1.48.0 // indirect
	go.opentelemetry.io/otel/log/global v1.48.0 // indirect
	go.opentelemetry.io/otel/sdk v1.48.0 // indirect
	go.opentelemetry.io/otel/trace v1.48.0 // indirect
	go.opentelemetry.io/proto/otlp v1.12.0 // indirect
	go.opentelemetry.io/proto/slim/otlp v1.11.1 // indirect
	golang.org/x/crypto v0.62.0 // indirect
	golang.org/x/exp v0.0.0-20261221221335-b60be12c2001 // indirect
	golang.org/x/image v0.48.0 // indirect
	golang.org/x/mod v0.44.0 // indirect
	golang.org/x/term v0.49.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	golang.org/x/time v0.16.0 // indirect
	golang.org/x/tools v0.54.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261208174415-ec42e8b014cb // indirect
	google.golang.org/grpc/cmd/protoc-gen-go-grpc v1.6.2 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

package cli

import (
	"context"

	"github.com/lesomnus/mkot"
	"github.com/lesomnus/mkot/pretty"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
)

// prettyId is the exporter payday logs through where `otel:` names none.
const prettyId = mkot.Id("pretty")

// readable has every pretty exporter of the configuration print what a call
// failed of (§31).
//
// The pretty exporter takes a record that carries an RPC's status code and
// its caller for the line of the call, and prints that line in its place:
// the method, the code, the elapsed time, and nothing else the record says.
// payday's record of why a call was answered Internal carries both beside
// the `err` a caller is told to look here for, so the log showed a second,
// emptier line of the call and never the cause. See [plain].
//
// An exporter the configuration does not name is the default one, and
// prints INFO and above; `otel.exporters.pretty: {}` written down prints
// DEBUG as well.
func readable(c *mkot.Config) {
	if c.Exporters == nil {
		c.Exporters = map[mkot.Id]mkot.ExporterConfig{}
	}
	if _, ok := c.Exporters[prettyId]; !ok {
		c.Exporters[prettyId] = prettyExporter{ExporterConfig: pretty.ExporterConfig{}, min: log.SeverityInfo}
	}
	for id, v := range c.Exporters {
		switch v := v.(type) {
		case pretty.ExporterConfig:
			c.Exporters[id] = prettyExporter{ExporterConfig: v}
		case *pretty.ExporterConfig:
			c.Exporters[id] = prettyExporter{ExporterConfig: *v}
		}
	}
}

type prettyExporter struct {
	pretty.ExporterConfig
	min log.Severity
}

func (e prettyExporter) LogExporter(ctx context.Context) (sdklog.Exporter, []sdklog.LoggerProviderOption, error) {
	next, _, err := e.ExporterConfig.LogExporter(ctx)
	if err != nil {
		return nil, nil, err
	}
	v := plainExporter{next, e.min}

	// The processor is made here again, since the one the exporter came
	// with exports past this.
	return v, []sdklog.LoggerProviderOption{sdklog.WithProcessor(sdklog.NewSimpleProcessor(v))}, nil
}

type plainExporter struct {
	sdklog.Exporter
	min log.Severity
}

func (e plainExporter) Export(ctx context.Context, records []sdklog.Record) error {
	out := make([]sdklog.Record, 0, len(records))
	for _, r := range records {
		if r.Severity() != log.SeverityUndefined && r.Severity() < e.min {
			continue
		}
		out = append(out, plain(r))
	}

	return e.Exporter.Export(ctx, out)
}

// plain is a record the pretty exporter prints as its message and its
// attributes, where it would have taken it for the line of a call: one with
// a status code and no elapsed time, which every call's own line has. The
// code goes, whose name stays beside it, and the caller is said by a name
// the exporter does not read.
func plain(r sdklog.Record) sdklog.Record {
	var code, elapsed bool
	attrs := make([]attribute.KeyValue, 0, r.AttributesLen())
	r.WalkAttributes(func(kv attribute.KeyValue) bool {
		switch kv.Key {
		case semconv.RPCGRPCStatusCodeKey:
			code = true
			return true
		case "server.elapsed_ns", "client.elapsed_ns":
			elapsed = true
		case semconv.NetworkPeerAddressKey:
			kv.Key = "peer"
		}
		attrs = append(attrs, kv)

		return true
	})
	if !code || elapsed {
		return r
	}
	r = r.Clone()
	r.SetAttributes(attrs...)

	return r
}

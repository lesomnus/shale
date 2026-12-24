package e2e_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/exporthttp"
)

// A range across a change of the encoder that one file cannot hold says, when
// asked first, the parts that download, and each of them does.
func TestNativeExportAcrossEncoderChange(t *testing.T) {
	c := start(t, func(c *cmd.Config) { c.Export.Enabled = true })
	ctx := t.Context()
	admin := c.dial("@acme/admin")
	src := exportSource(t, admin)
	laminae := api.NewLaminaServiceClient(admin)
	body, err := os.ReadFile(filepath.Join("..", "fmp4", "testdata", "av.mp4"))
	require.NoError(t, err)
	// Another PPS in the init segment, as another entropy coding has.
	other := bytes.Clone(body)
	avcC := bytes.Index(other, []byte("avcC"))
	require.Positive(t, avcC)
	sps := int(other[avcC+10])<<8 | int(other[avcC+11])
	other[avcC+12+sps+3+1] ^= 0x10

	begun := time.Now().Add(-time.Hour).Truncate(time.Second)
	change := begun.Add(10 * time.Second)
	for at, b := range map[time.Time][]byte{begun: body, change: other} {
		al, err := laminae.Allocate(ctx, api.LaminaAllocateRequest_builder{
			Source: api.SourceRef_builder{Id: src.GetId()}.Build(), DateStarted: timestamppb.New(at),
		}.Build())
		require.NoError(t, err)
		require.Equal(t, http.StatusCreated, put(t, al, b, at.Add(6*time.Second)))
		require.Eventually(t, func() bool {
			row, err := laminae.Get(ctx, api.LaminaGetRequest_builder{Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build()}.Build())
			return err == nil && row.GetState() == api.LaminaState_LAMINA_STATE_COMMITTED
		}, 10*time.Second, 100*time.Millisecond, "the recording committed")
	}
	base := exportHTTPBase(t, c, cmd.SurfaceTenant)
	ask := func(from, to time.Time, query string) *http.Response {
		out, err := laminae.Export(ctx, api.LaminaExportRequest_builder{
			Source: api.SourceRef_builder{Id: src.GetId()}.Build(), DateFrom: timestamppb.New(from), DateTo: timestamppb.New(to),
		}.Build())
		require.NoError(t, err)
		return exportHTTPGet(t, base+out.GetUrl()+query)
	}
	end := begun.Add(time.Minute)
	resp := ask(begun, end, "&check=1")
	defer resp.Body.Close()
	require.Equal(t, http.StatusUnprocessableEntity, resp.StatusCode)
	var said exporthttp.Changed
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&said))
	require.Equal(t, "encoder_changed", said.Error)
	require.Len(t, said.Changes, 1)
	require.WithinDuration(t, change, said.Changes[0], 0)
	require.Len(t, said.Parts, 2)
	for _, p := range said.Parts {
		resp := ask(p.From, p.To, "&check=1")
		resp.Body.Close()
		require.Equal(t, http.StatusNoContent, resp.StatusCode)
		resp = ask(p.From, p.To, "")
		resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, "video/mp4", resp.Header.Get("Content-Type"))
	}
}

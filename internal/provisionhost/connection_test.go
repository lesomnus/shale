package provisionhost

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/lesomnus/shale/camera"
	"github.com/stretchr/testify/require"
)

const (
	firstKey  = "rt_fixture-key-number-one-of-nobody"
	secondKey = "rt_fixture-key-number-two-of-nobody"
)

func TestCPKeyIsReadForEachCall(t *testing.T) {
	path := filepath.Join(t.TempDir(), "key")
	require.NoError(t, os.WriteFile(path, []byte(firstKey+"\n"), 0600))
	credential := bearerCredential{Path: path, Secure: true}
	require.True(t, credential.RequireTransportSecurity())
	md, err := credential.GetRequestMetadata(context.Background())
	require.NoError(t, err)
	require.Equal(t, map[string]string{"authorization": "Bearer " + firstKey}, md)
	require.NoError(t, os.WriteFile(path, []byte(secondKey+"\n"), 0600))
	md, err = credential.GetRequestMetadata(context.Background())
	require.NoError(t, err)
	require.Equal(t, map[string]string{"authorization": "Bearer " + secondKey}, md)
	require.NoError(t, os.Chmod(path, 0644))
	md, err = credential.GetRequestMetadata(context.Background())
	require.Error(t, err)
	require.NotContains(t, err.Error(), secondKey)
	require.Nil(t, md)
	require.NoError(t, os.Remove(path))
	md, err = credential.GetRequestMetadata(context.Background())
	require.Error(t, err)
	require.Nil(t, md)
}

func TestCPAuthenticationIsExplicitAndUnambiguous(t *testing.T) {
	path := filepath.Join(t.TempDir(), "key")
	require.NoError(t, os.WriteFile(path, []byte(firstKey+"\n"), 0600))
	base := ConnectionConfig{URL: "http://127.0.0.1:7500", AllowLoopbackHTTP: true}
	_, err := connectionGRPC(base)
	require.ErrorIs(t, err, camera.ErrAuthRequired)
	both := base
	both.TokenFile, both.CertFile, both.KeyFile = path, "cert", "key"
	_, err = connectionGRPC(both)
	require.ErrorIs(t, err, camera.ErrInvalid)
	base.TokenFile = path
	conn, err := connectionGRPC(base)
	require.NoError(t, err)
	conn.Close()
	base.AllowLoopbackHTTP = false
	_, err = connectionGRPC(base)
	require.ErrorIs(t, err, camera.ErrForbidden)
	base.URL, base.AllowLoopbackHTTP = "http://192.0.2.1:7500", true
	_, err = connectionGRPC(base)
	require.ErrorIs(t, err, camera.ErrForbidden)
	base.URL = "https://shale.example:7500"
	conn, err = connectionGRPC(base)
	require.NoError(t, err)
	conn.Close()
	base.TokenFile = filepath.Join(t.TempDir(), "missing")
	_, err = connectionGRPC(base)
	require.Error(t, err)
}

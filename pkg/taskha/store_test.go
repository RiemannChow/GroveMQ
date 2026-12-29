package taskha

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/storage"
	v3 "go.etcd.io/etcd/client/v3"
)

func TestConfig(t *testing.T) {
	for _, e := range []string{"", "localhost:2379", "https://a,http://b", "http://n/path", "http://a,"} {
		_, err := Dial(e, "", "", "")
		require.Error(t, err)
	}
	_, err := Dial("http://localhost:1234", "ca", "", "")
	require.Error(t, err)
	_, err = New(&v3.Client{}, "../a")
	require.Error(t, err)
}

// Each test owns its data and listens only on ephemeral loopback ports.
func localCluster(t *testing.T, n int) (*v3.Client, []*exec.Cmd) {
	t.Helper()
	exe := os.Getenv("GROVEMQ_TEST_ETCD")
	if exe == "" {
		t.Skip("run scripts/test-task-ha.sh for real etcd tests")
	}
	var listeners []net.Listener
	addr := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		listeners = append(listeners, l)
		return "http://" + l.Addr().String()
	}
	var peers, endpoints, initial []string
	for i := 0; i < n; i++ {
		peer := addr()
		endpoints = append(endpoints, addr())
		peers = append(peers, peer)
		initial = append(initial, fmt.Sprintf("node%d=%s", i, peer))
	}
	for _, l := range listeners {
		_ = l.Close()
	}
	var nodes []*exec.Cmd
	for i := 0; i < n; i++ {
		cmd := exec.Command(exe, "--name", fmt.Sprintf("node%d", i), "--data-dir", t.TempDir(), "--listen-client-urls", endpoints[i], "--advertise-client-urls", endpoints[i], "--listen-peer-urls", peers[i], "--initial-advertise-peer-urls", peers[i], "--initial-cluster", strings.Join(initial, ","), "--log-level", "error", "--max-request-bytes", "8388608")
		cmd.Stderr = os.Stderr
		require.NoError(t, cmd.Start())
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
		nodes = append(nodes, cmd)
	}
	client, err := Dial(strings.Join(endpoints, ","), "", "", "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, err = client.Get(ctx, "ready")
	require.NoError(t, err)
	return client, nodes
}

func TestEtcdConcurrentAcquisitionAndFencing(t *testing.T) {
	c, _ := localCluster(t, 3)
	cluster, err := New(c, "plant")
	require.NoError(t, err)
	var wg sync.WaitGroup
	wins := make(chan *Term, 8)
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			term, err := cluster.TryAcquire(t.Context(), fmt.Sprint(i), 15)
			if err == nil {
				wins <- term
			} else if !errors.Is(err, ErrStandby) {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	require.Len(t, wins, 1)
	old := <-wins
	require.NoError(t, old.Renew())
	for i := range 25 {
		require.NoError(t, old.Set(fmt.Sprintf("job%02d", i), []byte("first")))
	}
	var keys []string
	require.NoError(t, old.ForEach(func(key string, b []byte) error {
		if len(keys) == 0 {
			require.NoError(t, old.Set("job20", []byte("next")))
		}
		require.Equal(t, "first", string(b))
		keys = append(keys, key)
		return nil
	}))
	require.Len(t, keys, 25)
	// Revoke externally so old still believes it is serving.
	owner, err := cluster.Owner(t.Context())
	require.NoError(t, err)
	_, err = c.Revoke(t.Context(), old.lease)
	require.NoError(t, err)
	next, err := cluster.TryAcquire(t.Context(), owner.Node, 10)
	require.NoError(t, err)
	defer next.Release()
	require.Greater(t, next.Revision(), old.Revision())
	require.ErrorIs(t, old.Set("job20", []byte("stale")), ErrStandby)
	require.ErrorIs(t, old.Delete("job20"), ErrStandby)
	value, err := next.Get("job20")
	require.NoError(t, err)
	require.Equal(t, []byte("next"), value)
	other, _ := New(c, "other")
	isolated, err := other.TryAcquire(t.Context(), "other", 10)
	require.NoError(t, err)
	defer isolated.Release()
	_, err = isolated.Get("job20")
	require.ErrorIs(t, err, storage.ErrNotFound)
}

func TestEtcdLossOfQuorumStopsWrites(t *testing.T) {
	c, nodes := localCluster(t, 3)
	cluster, _ := New(c, "line")
	term, err := cluster.TryAcquire(t.Context(), "n", 15)
	require.NoError(t, err)
	require.NoError(t, term.Set("job", []byte("good")))
	for _, node := range nodes[:2] {
		require.NoError(t, node.Process.Kill())
		_ = node.Wait()
	}
	require.Error(t, term.Set("job", []byte("uncertain")))
	select {
	case <-term.Done():
	default:
		t.Fatal("failed write did not retire coordinator")
	}
	require.ErrorIs(t, term.Set("job", []byte("unsafe")), ErrStandby)
}

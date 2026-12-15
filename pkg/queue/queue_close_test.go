package queue

import (
	"context"
	"testing"

	"github.com/koordinator-sh/koord-queue/pkg/apis/scheduling/v1alpha1"
	"github.com/koordinator-sh/koord-queue/pkg/test/fake"
	"github.com/stretchr/testify/require"
)

func TestCloseStopsQueueStatusSync(t *testing.T) {
	q := NewQueueForTesting("q1", nil)
	q.fw = fake.NewFakeHandle(nil)
	q.queue = &v1alpha1.Queue{}
	q.Run()
	require.NotNil(t, q.stopCtx)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop := q.stopCtx
	q.stopCtx = func() { stop(); cancel() }
	q.Close()
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.Nil(t, q.stopCtx)
	q.Close()
}

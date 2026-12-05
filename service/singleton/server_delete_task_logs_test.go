package singleton

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nezhahq/nezha/model"
	pb "github.com/nezhahq/nezha/proto"
)

func TestServerDeleteForgetsAgentTaskLogs(t *testing.T) {
	stream := &blockedTaskStream{
		capturedTaskStream: capturedTaskStream{tasks: make(chan *pb.Task, 2*model.DefaultAgentCommandQueueCapacity)},
		release:            make(chan struct{}),
	}
	t.Cleanup(func() { close(stream.release) })
	server := withTaskStream(&model.Server{Common: model.Common{ID: 623}, UUID: "delete-task-logs"}, stream)
	// One command is held in Send, the queue fills up and the next is dropped,
	// which gives the server log aggregation state.
	var err error
	for range model.DefaultAgentCommandQueueCapacity + 2 {
		if err = server.QueueTask(&pb.Task{Type: model.TaskTypeCommand}); err != nil {
			break
		}
	}
	require.ErrorIs(t, err, model.ErrTaskQueueFull)
	require.True(t, model.HasAgentTaskLogs(623))

	servers := &ServerClass{
		class:    class[uint64, *model.Server]{list: map[uint64]*model.Server{623: server}},
		uuidToID: map[string]uint64{"delete-task-logs": 623},
	}
	servers.Delete([]uint64{623})
	require.False(t, model.HasAgentTaskLogs(623), "a deleted server must not keep log state until restart")
}

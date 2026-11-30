package real

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"raftsim/linear"
	"raftsim/raft"
)

const (
	maxWireFrame = 64 << 20
	peerTimeout  = 500 * time.Millisecond
	clientLimit  = 5 * time.Second
)

type wireKind uint8

const (
	wireRaft wireKind = iota + 1
	wirePropose
	wireStatus
)

type wireRequest struct {
	Kind    wireKind
	Message *raft.Message `json:",omitempty"`
	Command *raft.Command `json:",omitempty"`
}

type wireResponse struct {
	Status   *Status        `json:",omitempty"`
	Output   *linear.Output `json:",omitempty"`
	Error    string         `json:",omitempty"`
	Redirect bool           `json:",omitempty"`
	Leader   int            `json:",omitempty"`
}

type tcpNetwork struct {
	id       int
	listener net.Listener
	inbox    chan raft.Message
	queues   map[int]chan raft.Message
	runtime  *Runtime
	workers  sync.WaitGroup
	mu       sync.Mutex
	accepted map[net.Conn]struct{}
}

var _ raft.Network = (*tcpNetwork)(nil)

func newTCPNetwork(cfg Config, runtime *Runtime) *tcpNetwork {
	network := &tcpNetwork{
		id: cfg.ID, listener: cfg.Listener, inbox: make(chan raft.Message, 1024),
		queues: make(map[int]chan raft.Message), runtime: runtime,
		accepted: make(map[net.Conn]struct{}),
	}
	for id, address := range cfg.Peers {
		if id == cfg.ID {
			continue
		}
		queue := make(chan raft.Message, 256)
		network.queues[id] = queue
		network.workers.Add(1)
		go network.transmit(address, queue)
	}
	network.workers.Add(1)
	go network.accept()
	return network
}

func (network *tcpNetwork) Send(message raft.Message) {
	if queue := network.queues[message.To]; queue != nil {
		select {
		case queue <- message:
		default:
			// A full peer queue is a dropped network message. Raft retransmits.
		}
	}
}

func (network *tcpNetwork) transmit(address string, queue <-chan raft.Message) {
	defer network.workers.Done()
	var conn net.Conn
	defer func() {
		if conn != nil {
			conn.Close()
		}
	}()
	for {
		select {
		case <-network.runtime.stop:
			return
		case message := <-queue:
			if conn == nil {
				var err error
				conn, err = net.DialTimeout("tcp", address, peerTimeout)
				if err != nil {
					continue
				}
			}
			conn.SetWriteDeadline(time.Now().Add(peerTimeout))
			if err := writeFrame(conn, wireRequest{Kind: wireRaft, Message: &message}); err != nil {
				conn.Close()
				conn = nil
			}
		}
	}
}

func (network *tcpNetwork) accept() {
	defer network.workers.Done()
	for {
		conn, err := network.listener.Accept()
		if err != nil {
			select {
			case <-network.runtime.stop:
				return
			case <-time.After(10 * time.Millisecond):
				continue
			}
		}
		network.mu.Lock()
		select {
		case <-network.runtime.stop:
			network.mu.Unlock()
			conn.Close()
			return
		default:
			network.accepted[conn] = struct{}{}
		}
		network.mu.Unlock()
		network.workers.Add(1)
		go network.receive(conn)
	}
}

func (network *tcpNetwork) receive(conn net.Conn) {
	defer network.workers.Done()
	defer func() {
		conn.Close()
		network.mu.Lock()
		delete(network.accepted, conn)
		network.mu.Unlock()
	}()
	idleLimit := clientLimit
	for {
		conn.SetReadDeadline(time.Now().Add(idleLimit))
		var request wireRequest
		if err := readFrame(conn, &request); err != nil {
			return
		}
		if request.Kind != wireRaft {
			network.answer(conn, request)
			idleLimit = clientLimit
			continue
		}
		message := request.Message
		if message == nil || message.To != network.id || network.queues[message.From] == nil {
			return
		}
		// A configured heartbeat can be longer than a client's idle limit.
		idleLimit = max(clientLimit, network.runtime.clock.electionMax)
		select {
		case network.inbox <- *message:
		case <-network.runtime.stop:
			return
		}
	}
}

func (network *tcpNetwork) answer(conn net.Conn, request wireRequest) {
	ctx, cancel := context.WithTimeout(context.Background(), clientLimit)
	defer cancel()
	var response wireResponse
	var err error
	switch request.Kind {
	case wireStatus:
		var status Status
		status, err = network.runtime.Status(ctx)
		response.Status = &status
	case wirePropose:
		if request.Command == nil {
			err = errors.New("proposal is missing a command")
			break
		}
		var output linear.Output
		output, err = network.runtime.Propose(ctx, *request.Command)
		response.Output = &output
	default:
		err = errors.New("unknown request type")
	}
	if err != nil {
		response.Error = err.Error()
		var redirect *NotLeaderError
		if errors.As(err, &redirect) {
			response.Redirect = true
			response.Leader = redirect.Leader
		}
	}
	conn.SetWriteDeadline(time.Now().Add(peerTimeout))
	writeFrame(conn, response)
}

func (network *tcpNetwork) close() {
	network.listener.Close()
	network.mu.Lock()
	for conn := range network.accepted {
		conn.Close()
	}
	network.mu.Unlock()
	network.workers.Wait()
}

func readFrame(reader io.Reader, target any) error {
	var header [4]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return err
	}
	size := binary.BigEndian.Uint32(header[:])
	if size == 0 || size > maxWireFrame {
		return fmt.Errorf("invalid TCP frame size %d", size)
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(reader, data); err != nil {
		return err
	}
	return json.Unmarshal(data, target)
}

func writeFrame(writer io.Writer, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if len(data) > maxWireFrame {
		return fmt.Errorf("TCP frame exceeds %d bytes", maxWireFrame)
	}
	frame := make([]byte, 4+len(data))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(data)))
	copy(frame[4:], data)
	written, err := writer.Write(frame)
	if err == nil && written != len(frame) {
		return io.ErrShortWrite
	}
	return err
}

func RemoteStatus(ctx context.Context, address string) (Status, error) {
	response, err := remote(ctx, address, wireRequest{Kind: wireStatus})
	if err != nil {
		return Status{}, err
	}
	if response.Status == nil {
		return Status{}, errors.New("server did not return status")
	}
	return *response.Status, nil
}

func RemotePropose(ctx context.Context, address string, command raft.Command) (linear.Output, error) {
	conn, err := dialRemote(ctx, address)
	if err != nil {
		return linear.Output{}, err
	}
	defer conn.Close()
	return proposeRemote(ctx, conn, command)
}

func proposeRemote(ctx context.Context, conn net.Conn, command raft.Command) (linear.Output, error) {
	response, err := exchangeRemote(ctx, conn, wireRequest{Kind: wirePropose, Command: &command})
	if err != nil {
		return linear.Output{}, err
	}
	if response.Output == nil {
		return linear.Output{}, errors.New("server did not return a proposal result")
	}
	return *response.Output, nil
}

func remote(ctx context.Context, address string, request wireRequest) (wireResponse, error) {
	conn, err := dialRemote(ctx, address)
	if err != nil {
		return wireResponse{}, err
	}
	defer conn.Close()
	return exchangeRemote(ctx, conn, request)
}

func dialRemote(ctx context.Context, address string) (net.Conn, error) {
	dialer := net.Dialer{Timeout: peerTimeout}
	return dialer.DialContext(ctx, "tcp", address)
}

func exchangeRemote(ctx context.Context, conn net.Conn, request wireRequest) (wireResponse, error) {
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	deadline := time.Now().Add(clientLimit + peerTimeout)
	if limit, ok := ctx.Deadline(); ok && limit.Before(deadline) {
		deadline = limit
	}
	conn.SetDeadline(deadline)
	if err := writeFrame(conn, request); err != nil {
		return wireResponse{}, remoteIOError(ctx, err)
	}
	var response wireResponse
	if err := readFrame(conn, &response); err != nil {
		return wireResponse{}, remoteIOError(ctx, err)
	}
	if response.Redirect {
		return wireResponse{}, &NotLeaderError{Leader: response.Leader}
	}
	if response.Error != "" {
		return wireResponse{}, errors.New(response.Error)
	}
	return response, nil
}

func remoteIOError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

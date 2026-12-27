package rmqc

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/zap"
)

const (
	pusherWindow           = 1000
	pusherHandshakeTimeout = 5 * time.Second
	pusherAbortTimeout     = time.Second
	pusherRedialInterval   = time.Second
)

var (
	ErrPusherTimeout = errors.New("RabbitMQ did not answer the pusher in time")
	ErrPusherClosed  = errors.New("the pusher is closed")
)

// pusherConnection keeps one connection and its channels between the pushes. It connects on the
// first push and again after the connection is lost
type pusherConnection struct {
	dsn     string
	declare func(channel *amqp.Channel) error
	timeout time.Duration
	logger  *zap.Logger

	slots  chan struct{}
	idle   chan *pusherChannel
	closed atomic.Bool

	mu         sync.Mutex
	connection *amqp.Connection
	dialErr    error
	dialedAt   time.Time
}

type pusherChannel struct {
	*confirmedChannel
	connection *amqp.Connection
}

func (p *pusherConnection) publish(exchange, key string, bodies [][]byte) error {
	if p.closed.Load() {
		return errors.WithStack(ErrPusherClosed)
	}

	select {
	case p.slots <- struct{}{}:
		defer func() { <-p.slots }()
	case <-time.After(p.timeout):
		return errors.Wrap(ErrPusherTimeout, "no free channel")
	}

	for start := 0; start < len(bodies); start += pusherWindow {
		end := min(start+pusherWindow, len(bodies))

		if err := p.publishWindow(exchange, key, bodies[start:end]); err != nil {
			return errors.Wrapf(err, "failed to publish jobs %d-%d", start, end-1)
		}
	}

	return nil
}

func (p *pusherConnection) publishWindow(exchange, key string, bodies [][]byte) error {
	select {
	case channel := <-p.idle:
		unpublished, err := p.publishTo(channel, exchange, key, bodies)
		if err == nil || errors.Is(err, ErrPusherTimeout) {
			return err
		}

		p.logger.Warn("publishing jobs again on a new channel", zap.Int("count", len(unpublished)), zap.Error(err))

		bodies = unpublished
	default:
	}

	channel, err := p.openChannel()
	if err != nil {
		return err
	}

	_, err = p.publishTo(channel, exchange, key, bodies)

	return err
}

func (p *pusherConnection) publishTo(
	channel *pusherChannel,
	exchange, key string,
	bodies [][]byte,
) (unpublished [][]byte, err error) {
	watchdog := p.watch(channel.connection)

	unpublished, err = channel.publish(exchange, key, bodies, nil)
	if err != nil {
		_ = channel.Close()
	}

	inTime := watchdog.Stop()

	if err != nil && !inTime {
		return unpublished, errors.WithStack(ErrPusherTimeout)
	}

	if err == nil && inTime {
		p.idle <- channel
	}

	return unpublished, err
}

func (p *pusherConnection) openChannel() (*pusherChannel, error) {
	connection, err := p.connect()
	if err != nil {
		return nil, err
	}

	watchdog := p.watch(connection)

	channel, err := p.setupChannel(connection)
	if !watchdog.Stop() {
		return nil, errors.WithStack(ErrPusherTimeout)
	}
	if err != nil {
		return nil, err
	}

	return &pusherChannel{confirmedChannel: channel, connection: connection}, nil
}

func (p *pusherConnection) setupChannel(connection *amqp.Connection) (*confirmedChannel, error) {
	channel, err := connection.Channel()
	if err != nil {
		return nil, errors.WithStack(err)
	}

	if err = p.declare(channel); err != nil {
		_ = channel.Close()

		return nil, err
	}

	return newConfirmedChannel(channel)
}

func (p *pusherConnection) connect() (*amqp.Connection, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed.Load() {
		return nil, errors.WithStack(ErrPusherClosed)
	}

	if p.connection != nil && !p.connection.IsClosed() {
		return p.connection, nil
	}

	if p.dialErr != nil && time.Since(p.dialedAt) < pusherRedialInterval {
		return nil, p.dialErr
	}

	connection, err := amqp.DialConfig(
		p.dsn,
		amqp.Config{Locale: "en_US", Dial: amqp.DefaultDial(min(p.timeout, pusherHandshakeTimeout))},
	)
	p.dialedAt = time.Now()
	p.dialErr = errors.WithStack(err)

	if err != nil {
		if connection != nil {
			p.abort(connection)
		}

		return nil, p.dialErr
	}

	p.connection = connection

	return connection, nil
}

// watch closes the connection when RabbitMQ is stuck, nothing else interrupts a blocked write
func (p *pusherConnection) watch(connection *amqp.Connection) *time.Timer {
	return time.AfterFunc(p.timeout, func() { p.abort(connection) })
}

func (p *pusherConnection) abort(connection *amqp.Connection) {
	err := connection.CloseDeadline(time.Now().Add(pusherAbortTimeout))
	if err != nil && !errors.Is(err, amqp.ErrClosed) {
		p.logger.Error("failed to close connection", zap.Error(err))
	}
}

func (p *pusherConnection) close() error {
	p.closed.Store(true)

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.connection == nil {
		return nil
	}

	err := p.connection.CloseDeadline(time.Now().Add(pusherHandshakeTimeout))
	if errors.Is(err, amqp.ErrClosed) {
		return nil
	}

	return errors.WithStack(err)
}

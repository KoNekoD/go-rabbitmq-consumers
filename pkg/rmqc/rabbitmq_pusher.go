package rmqc

import (
	"encoding/json"
	"math"
	"time"

	"github.com/pkg/errors"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.uber.org/zap"
)

type Pusher struct {
	/** RabbitMQ */
	dsn string

	/** Exchange */
	exchangeName       string
	exchangeKind       ExchangeKind
	exchangeDurable    bool
	exchangeAutoDelete bool
	exchangeInternal   bool
	exchangeNoWait     bool
	exchangeArgs       amqp.Table

	/** Queue */
	queueName       string
	queueDurable    bool
	queueAutoDelete bool
	queueExclusive  bool
	queueNoWait     bool
	queueArgs       amqp.Table

	/** Queue Bind */
	queueBindKey    string
	queueBindNoWait bool
	queueBindArgs   amqp.Table

	/** Connection */
	channels   int
	timeout    time.Duration
	connection *pusherConnection

	logger *zap.Logger
}

type PusherOption func(*Pusher)

func WithPusherExchangeName(exchangeName string) PusherOption {
	return func(c *Pusher) {
		c.exchangeName = exchangeName
	}
}

func WithPusherExchangeKind(exchangeKind ExchangeKind) PusherOption {
	return func(c *Pusher) {
		c.exchangeKind = exchangeKind
	}
}

func WithPusherExchangeDurable(exchangeDurable bool) PusherOption {
	return func(c *Pusher) {
		c.exchangeDurable = exchangeDurable
	}
}

func WithPusherExchangeAutoDelete(exchangeAutoDelete bool) PusherOption {
	return func(c *Pusher) {
		c.exchangeAutoDelete = exchangeAutoDelete
	}
}

func WithPusherExchangeInternal(exchangeInternal bool) PusherOption {
	return func(c *Pusher) {
		c.exchangeInternal = exchangeInternal
	}
}

func WithPusherExchangeNoWait(exchangeNoWait bool) PusherOption {
	return func(c *Pusher) {
		c.exchangeNoWait = exchangeNoWait
	}
}

func WithPusherExchangeArgs(exchangeArgs amqp.Table) PusherOption {
	return func(c *Pusher) {
		c.exchangeArgs = exchangeArgs
	}
}

func WithPusherQueueDurable(queueDurable bool) PusherOption {
	return func(c *Pusher) {
		c.queueDurable = queueDurable
	}
}

func WithPusherQueueAutoDelete(queueAutoDelete bool) PusherOption {
	return func(c *Pusher) {
		c.queueAutoDelete = queueAutoDelete
	}
}

func WithPusherQueueExclusive(queueExclusive bool) PusherOption {
	return func(c *Pusher) {
		c.queueExclusive = queueExclusive
	}
}

func WithPusherQueueNoWait(queueNoWait bool) PusherOption {
	return func(c *Pusher) {
		c.queueNoWait = queueNoWait
	}
}

func WithPusherQueueArgs(queueArgs amqp.Table) PusherOption {
	return func(c *Pusher) {
		c.queueArgs = queueArgs
	}
}

func WithPusherQueueBindKey(queueBindKey string) PusherOption {
	return func(c *Pusher) {
		c.queueBindKey = queueBindKey
	}
}

func WithPusherQueueBindNoWait(queueBindNoWait bool) PusherOption {
	return func(c *Pusher) {
		c.queueBindNoWait = queueBindNoWait
	}
}

func WithPusherQueueBindArgs(queueBindArgs amqp.Table) PusherOption {
	return func(c *Pusher) {
		c.queueBindArgs = queueBindArgs
	}
}

// WithPusherChannels sets how many pushes can run at the same time, the others wait
func WithPusherChannels(channels int) PusherOption {
	return func(c *Pusher) {
		c.channels = channels
	}
}

// WithPusherTimeout limits the wait for RabbitMQ, 0 means no limit
func WithPusherTimeout(timeout time.Duration) PusherOption {
	return func(c *Pusher) {
		c.timeout = timeout
	}
}

func WithPusherLogger(logger *zap.Logger) PusherOption {
	return func(c *Pusher) {
		c.logger = logger
	}
}

// NewPusher does not connect, the first push does. Copies of a pusher share one connection
func NewPusher(dsn string, options ...PusherOption) Pusher {
	cleanDsn, queueName := unwrapQueueFromDSN(dsn)

	c := Pusher{
		dsn:             cleanDsn,
		exchangeName:    queueName,
		exchangeKind:    ExchangeFanout,
		queueName:       queueName,
		exchangeDurable: true,
		queueDurable:    true,
		channels:        8,
		timeout:         15 * time.Second,
		logger:          zap.Must(zap.NewDevelopment()),
	}

	for _, option := range options {
		option(&c)
	}

	if c.timeout <= 0 {
		c.timeout = math.MaxInt64
	}

	c.connection = &pusherConnection{
		dsn:     c.dsn,
		declare: c.declare,
		timeout: c.timeout,
		logger:  c.logger,
		slots:   make(chan struct{}, max(c.channels, 1)),
		idle:    make(chan *pusherChannel, max(c.channels, 1)),
	}

	return c
}

func (c *Pusher) Push(job any) error {
	return c.PushMany(job)
}

func (c *Pusher) PushMany(jobs ...any) error {
	if len(jobs) == 0 {
		return nil
	}

	bodies := make([][]byte, 0, len(jobs))
	for i, job := range jobs {
		body, err := json.Marshal(job)
		if err != nil {
			return errors.Wrapf(err, "failed to marshal job %d", i)
		}

		bodies = append(bodies, body)
	}

	return c.connection.publish(c.exchangeName, c.queueBindKey, bodies)
}

// Close closes the connection, pushes after it fail with ErrPusherClosed
func (c *Pusher) Close() error {
	return c.connection.close()
}

func (c *Pusher) declare(channel *amqp.Channel) error {
	err := channel.ExchangeDeclare(
		c.exchangeName,
		string(c.exchangeKind),
		c.exchangeDurable,
		c.exchangeAutoDelete,
		c.exchangeInternal,
		c.exchangeNoWait,
		c.exchangeArgs,
	)
	if err != nil {
		return errors.WithStack(err)
	}

	_, err = channel.QueueDeclare(
		c.queueName,
		c.queueDurable,
		c.queueAutoDelete,
		c.queueExclusive,
		c.queueNoWait,
		c.queueArgs,
	)
	if err != nil {
		return errors.WithStack(err)
	}

	err = channel.QueueBind(
		c.queueName,
		c.queueBindKey,
		c.exchangeName,
		c.queueBindNoWait,
		c.queueBindArgs,
	)

	return errors.WithStack(err)
}

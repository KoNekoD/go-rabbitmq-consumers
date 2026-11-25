package rmqc

import (
	"encoding/json"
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

func WithPusherLogger(logger *zap.Logger) PusherOption {
	return func(c *Pusher) {
		c.logger = logger
	}
}

func NewPusher(dsn string, options ...PusherOption) Pusher {
	cleanDsn, queueName := unwrapQueueFromDSN(dsn)

	c := Pusher{
		dsn:             cleanDsn,
		exchangeName:    queueName,
		exchangeKind:    ExchangeFanout,
		queueName:       queueName,
		exchangeDurable: true,
		queueDurable:    true,
		logger:          zap.Must(zap.NewDevelopment()),
	}

	for _, option := range options {
		option(&c)
	}

	return c
}

const pushManyWindow = 1000

func (c *Pusher) Push(job any) error {
	return c.PushMany(job)
}

func (c *Pusher) PushMany(jobs ...any) error {
	if len(jobs) == 0 {
		return nil
	}

	connection, err := amqp.Dial(c.dsn)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() {
		if err := connection.Close(); err != nil {
			c.logger.Error("failed to close connection", zap.Error(err))
		}
	}()

	channel, err := connection.Channel()
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() {
		if err := channel.Close(); err != nil {
			c.logger.Error("failed to close channel", zap.Error(err))
		}
	}()

	err = channel.ExchangeDeclare(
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
	if err != nil {
		return errors.WithStack(err)
	}

	publisher, err := newConfirmedPublisher(channel, min(len(jobs), pushManyWindow))
	if err != nil {
		return errors.WithStack(err)
	}

	sent := 0

	for i, job := range jobs {
		body, err := json.Marshal(job)
		if err != nil {
			return errors.Wrapf(err, "failed to marshal job %d", i)
		}

		if err = publisher.send(body, c.exchangeName, c.queueBindKey, nil); err != nil {
			return errors.Wrapf(err, "failed to publish job %d", i)
		}

		sent++

		if sent == publisher.window || i == len(jobs)-1 {
			if err = publisher.wait(sent); err != nil {
				return errors.Wrapf(err, "failed to publish jobs %d-%d", i-sent+1, i)
			}

			sent = 0
		}
	}

	return nil
}

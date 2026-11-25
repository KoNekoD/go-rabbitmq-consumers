package rmqc

import (
	"fmt"
	"time"

	"github.com/pkg/errors"
	amqp "github.com/rabbitmq/amqp091-go"
)

type confirmedPublisher struct {
	channel  *amqp.Channel
	window   int
	returns  chan amqp.Return
	confirms chan amqp.Confirmation
}

func newConfirmedPublisher(channel *amqp.Channel, window int) (*confirmedPublisher, error) {
	if err := channel.Confirm(false); err != nil {
		return nil, errors.WithStack(err)
	}

	p := &confirmedPublisher{
		channel:  channel,
		window:   window,
		returns:  channel.NotifyReturn(make(chan amqp.Return, window)),
		confirms: channel.NotifyPublish(make(chan amqp.Confirmation, window)),
	}

	return p, nil
}

func (p *confirmedPublisher) send(body []byte, exchange, key string, headers amqp.Table) error {
	err := p.channel.Publish(
		exchange,
		key,
		true,
		false,
		amqp.Publishing{
			ContentType:  JsonContentType,
			DeliveryMode: amqp.Persistent,
			Body:         body,
			Timestamp:    time.Now(),
			Headers:      headers,
		},
	)

	return errors.WithStack(err)
}

func (p *confirmedPublisher) wait(n int) error {
	nacked := 0

	for range n {
		confirmation, ok := <-p.confirms
		if !ok {
			return errors.New("publisher confirmation channel closed")
		}

		if !confirmation.Ack {
			nacked++
		}
	}

	if nacked > 0 {
		return errors.Errorf("RabbitMQ negatively acknowledged %d of %d publications", nacked, n)
	}

	select {
	case returned, ok := <-p.returns:
		if ok {
			return fmt.Errorf(
				"message was not routed: code=%d text=%s exchange=%s routing_key=%s",
				returned.ReplyCode,
				returned.ReplyText,
				returned.Exchange,
				returned.RoutingKey,
			)
		}
	default:
	}

	return nil
}

func publish(channel *amqp.Channel, body []byte, exchange, key string, headers amqp.Table) error {
	p, err := newConfirmedPublisher(channel, 1)
	if err != nil {
		return err
	}

	if err = p.send(body, exchange, key, headers); err != nil {
		return err
	}

	return p.wait(1)
}

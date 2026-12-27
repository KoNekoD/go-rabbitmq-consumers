package rmqc

import (
	"time"

	"github.com/pkg/errors"
	amqp "github.com/rabbitmq/amqp091-go"
)

type confirmedChannel struct {
	*amqp.Channel
	returns chan amqp.Return
}

func newConfirmedChannel(channel *amqp.Channel) (*confirmedChannel, error) {
	if err := channel.Confirm(false); err != nil {
		return nil, errors.WithStack(err)
	}

	return &confirmedChannel{Channel: channel, returns: channel.NotifyReturn(make(chan amqp.Return, 1))}, nil
}

// publish waits until RabbitMQ confirms every body. The bodies returned with an error are the ones
// that were not confirmed, the channel must not be used after that
func (c *confirmedChannel) publish(
	exchange, key string,
	bodies [][]byte,
	headers amqp.Table,
) (unpublished [][]byte, err error) {
	returns := c.returns
	handleReturn := func(returned amqp.Return, ok bool) {
		if !ok {
			returns = nil
			return
		}

		err = errors.Errorf(
			"message was not routed: code=%d text=%s exchange=%s routing_key=%s",
			returned.ReplyCode,
			returned.ReplyText,
			returned.Exchange,
			returned.RoutingKey,
		)
		unpublished = append(unpublished, returned.Body)
	}

	confirmations := make([]*amqp.DeferredConfirmation, 0, len(bodies))

	for i, body := range bodies {
		confirmation, publishErr := c.PublishWithDeferredConfirm(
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
		if publishErr != nil {
			err = errors.WithStack(publishErr)
			unpublished = append(unpublished, bodies[i:]...)

			break
		}

		confirmations = append(confirmations, confirmation)

		// A full channel of returns stops the whole connection, so it is read while publishing too
		select {
		case returned, ok := <-returns:
			handleReturn(returned, ok)
		default:
		}
	}

	for i, confirmation := range confirmations {
		for confirmed := false; !confirmed; {
			select {
			case <-confirmation.Done():
				confirmed = true
			case returned, ok := <-returns:
				handleReturn(returned, ok)
			}
		}

		if !confirmation.Acked() {
			err = errors.New("RabbitMQ did not acknowledge the publication")
			unpublished = append(unpublished, bodies[i])
		}
	}

	// RabbitMQ returns a message before confirming it, so the last return is already here
	select {
	case returned, ok := <-returns:
		handleReturn(returned, ok)
	default:
	}

	return unpublished, err
}

func publish(channel *amqp.Channel, body []byte, exchange, key string, headers amqp.Table) error {
	confirmed, err := newConfirmedChannel(channel)
	if err != nil {
		return err
	}

	_, err = confirmed.publish(exchange, key, [][]byte{body}, headers)

	return err
}

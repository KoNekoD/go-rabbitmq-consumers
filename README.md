# Go RabbitMQ Consumers Helpers

A set of tools for creating RabbitMQ consumers and message publishers

## Usage

```go
package consumers

import (
	"context"
	"github.com/KoNekoD/go-rabbitmq-consumers/pkg/rmqc"
	"github.com/pkg/errors"
	"time"
)

const exampleDsn = "amqp://guest:guest@localhost:5672/example_vhost/example_queue"

type ExampleJob struct {
	ID     int
	UserId int
}

type ExampleJobPublisher struct {
	pusher rmqc.Pusher
}

func NewExampleJobPublisher() *ExampleJobPublisher {
	pusher := rmqc.NewPusher(exampleDsn)

	return &ExampleJobPublisher{pusher: pusher}
}

func (p *ExampleJobPublisher) Publish(id int) error {
	job := ExampleJob{
		ID:     id,
		UserId: 111,
	}

	if err := p.pusher.Push(job); err != nil {
		return errors.WithStack(err)
	}

	return nil
}

// PublishMany waits for the confirmations of all jobs at once, which is much faster than Push in a loop
func (p *ExampleJobPublisher) PublishMany(ids []int) error {
	jobs := make([]any, 0, len(ids))
	for _, id := range ids {
		jobs = append(jobs, ExampleJob{ID: id, UserId: 111})
	}

	if err := p.pusher.PushMany(jobs...); err != nil {
		return errors.WithStack(err)
	}

	return nil
}

type ExampleConsumer struct {
	rmqc.AbstractConsumer[ExampleJob]
}

func NewExampleConsumer() *ExampleConsumer {
	dsn := exampleDsn

	c := &ExampleConsumer{
		AbstractConsumer: rmqc.NewAbstractConsumer[ExampleJob](dsn),
	}

	return rmqc.SetupConsumerChild(&c.AbstractConsumer, c)
}

func (c *ExampleConsumer) Handle(job ExampleJob) error {
	// Every job must be handled in hour
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()

	_ = ctx
	// Action logic goes here

	return nil
}
```

```go
package main

import (
	"my_project/pkg/consumers"
	"github.com/charmbracelet/log"
)

func main() {
	consumer := consumers.NewExampleConsumer()

	err := consumer.Init()
	if err != nil {
		log.Fatal("Example consumer error", "err", err)
	}
}

```

## Publishing

Create one pusher per queue and keep it: it connects on the first push and uses the same connection for the next ones.
A pusher is safe for concurrent use and its copies share the connection.

A push returns `nil` only after RabbitMQ has confirmed the jobs. When a kept connection turns out to be dead, the jobs
that were not confirmed are published once more over a new one, so after a restart of RabbitMQ a job can come twice.

- `WithPusherTimeout` limits the wait for RabbitMQ, 15 seconds by default, `0` means no limit. After it the push fails
  with `ErrPusherTimeout`, for example when RabbitMQ is out of memory or disk space
- `WithPusherChannels` sets how many pushes can run at the same time, 8 by default, the others wait
- `Close` closes the connection, pushes after it fail with `ErrPusherClosed`

## Retries

When `Handle` returns an error, the message is published again with a delay that grows from 5 seconds to 10 minutes.

Retries stop 14 days after the first failure: the message is acknowledged and the logger gets the error
`message dropped, retry time is over` with the queue, the body, the number of attempts, the time of the first failure
and the last error. The limit is checked only after a failed attempt, so a message that waited in the queue for a long
time is always handled at least once.

`WithMaxRetryDuration` changes the limit, `0` means that retries never stop:

```go
rmqc.NewAbstractConsumer[ExampleJob](dsn, rmqc.WithMaxRetryDuration[ExampleJob](24*time.Hour))
```

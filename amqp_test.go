package amqpwrapper

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel"
)

type acknowledger struct {
	err error
}

func (a acknowledger) Ack(uint64, bool) error        { return a.err }
func (a acknowledger) Nack(uint64, bool, bool) error { return a.err }
func (a acknowledger) Reject(uint64, bool) error     { return a.err }

func TestRedactURL(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{name: "with password", raw: "amqp://user:secret@rabbitmq:5672", want: "amqp://user:xxxxx@rabbitmq:5672"},
		{name: "with vhost", raw: "amqps://user:secret@rabbitmq:5671/qmt", want: "amqps://user:xxxxx@rabbitmq:5671/qmt"},
		{name: "without password", raw: "amqp://user@rabbitmq:5672", want: "amqp://user@rabbitmq:5672"},
		{name: "empty password", raw: "amqp://user:@rabbitmq:5672", want: "amqp://user:xxxxx@rabbitmq:5672"},
		{name: "without credentials", raw: "amqp://rabbitmq:5672", want: "amqp://rabbitmq:5672"},
		{name: "encoded special chars", raw: "amqp://user:s%40%23%3A%2F%3F@rabbitmq:5672", want: "amqp://user:xxxxx@rabbitmq:5672"},
		{name: "empty", raw: "", want: ""},
		{name: "unparsable", raw: "amqp://user:secret@rabbitmq:port\x7f", want: "<unparsable URL>"},
		{name: "fragment in password", raw: "amqp://user:1234#secret@rabbitmq:5672", want: "<unparsable URL>"},
		{name: "empty port before fragment", raw: "amqp://user:#secret@rabbitmq:5672", want: "<unparsable URL>"},
		{name: "query in password", raw: "amqp://user:1234?secret@rabbitmq:5672", want: "<unparsable URL>"},
		{name: "slash in password", raw: "amqp://user:1234/secret@rabbitmq:5672", want: "<unparsable URL>"},
		{name: "missing scheme", raw: "user:secret@rabbitmq:5672", want: "<unparsable URL>"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := redactURL(tt.raw); got != tt.want {
				t.Errorf("redactURL(%q) = %q, want %q", tt.raw, got, tt.want)
			}
		})
	}
}

func TestListenQueueStopsOnClosedDeliveryChannel(t *testing.T) {
	ch := &RabbitChannel{
		ctx:       context.Background(),
		cancel:    make(chan bool, 1),
		waitGroup: new(sync.WaitGroup),
	}

	msgChannel := make(chan amqp.Delivery)
	close(msgChannel)

	availableThreads := make(chan bool, defaultThreadsCount)
	availableThreads <- true

	stopped := make(chan struct{})
	go func() {
		ch.listenQueue("test", 1, msgChannel, nil, availableThreads)
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("listener is not stopped after its delivery channel is closed")
	}

	if len(ch.cancel) != 0 {
		t.Error("listener must not cancel the channel when its delivery channel is closed")
	}
	if len(availableThreads) != 1 {
		t.Errorf("availableThreads len = %d, want 1", len(availableThreads))
	}
	ch.waitGroup.Wait()
}

func TestProcessDeliveryNackFailure(t *testing.T) {
	tests := []struct {
		name       string
		nackErr    error
		wantCancel bool
		wantStop   bool
	}{
		{name: "channel is closed", nackErr: amqp.ErrClosed, wantCancel: false, wantStop: false},
		{name: "wrapped channel is closed", nackErr: fmt.Errorf("wrap: %w", amqp.ErrClosed), wantCancel: false, wantStop: false},
		{name: "other error", nackErr: errors.New("broken pipe"), wantCancel: true, wantStop: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ch := &RabbitChannel{
				ctx:    context.Background(),
				cancel: make(chan bool, 1),
				tracer: otel.Tracer("test"),
			}
			availableThreads := make(chan bool, 1)
			stopped := false
			stopConsumer := func() { stopped = true }

			delivery := amqp.Delivery{Acknowledger: acknowledger{err: tt.nackErr}}
			callback := func(context.Context, amqp.Delivery) error { return errors.New("action failed") }
			ch.processDelivery(delivery, "test", 1, callback, availableThreads, stopConsumer)

			if cancelled := len(ch.cancel) > 0; cancelled != tt.wantCancel {
				t.Errorf("channel cancelled = %v, want %v", cancelled, tt.wantCancel)
			}
			if stopped != tt.wantStop {
				t.Errorf("consumer stopped = %v, want %v", stopped, tt.wantStop)
			}
			if len(availableThreads) != 1 {
				t.Errorf("availableThreads len = %d, want 1", len(availableThreads))
			}
		})
	}
}

func TestProcessDeliveryConcurrentNackFailure(t *testing.T) {
	ch := &RabbitChannel{
		ctx:    context.Background(),
		cancel: make(chan bool, 1),
		tracer: otel.Tracer("test"),
	}
	const workers = 3
	availableThreads := make(chan bool, workers)
	stop := make(chan struct{})
	var stopOnce sync.Once
	stopConsumer := func() {
		stopOnce.Do(func() { close(stop) })
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	errs := []error{errors.New("broken pipe"), errors.New("eof"), nil}
	for _, ackErr := range errs {
		ackErr := ackErr
		go func() {
			defer wg.Done()
			delivery := amqp.Delivery{Acknowledger: acknowledger{err: ackErr}}
			callback := func(context.Context, amqp.Delivery) error {
				if ackErr == nil {
					return nil
				}
				return errors.New("action failed")
			}
			ch.processDelivery(delivery, "test", 1, callback, availableThreads, stopConsumer)
		}()
	}
	wg.Wait()

	select {
	case <-stop:
	default:
		t.Error("expected consumer stop channel to be closed")
	}
	if len(ch.cancel) != 1 {
		t.Errorf("ch.cancel len = %d, want 1", len(ch.cancel))
	}
	if len(availableThreads) != workers {
		t.Errorf("availableThreads len = %d, want %d", len(availableThreads), workers)
	}
}

type logLevels struct {
	mu     sync.Mutex
	levels []logrus.Level
}

func (l *logLevels) Levels() []logrus.Level { return logrus.AllLevels }

func (l *logLevels) Fire(entry *logrus.Entry) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.levels = append(l.levels, entry.Level)
	return nil
}

func TestProcessDeliveryAckFailure(t *testing.T) {
	prevLevel := logrus.GetLevel()
	logrus.SetLevel(logrus.InfoLevel)
	t.Cleanup(func() { logrus.SetLevel(prevLevel) })

	tests := []struct {
		name      string
		ackErr    error
		wantLevel logrus.Level
	}{
		{name: "channel is closed", ackErr: amqp.ErrClosed, wantLevel: logrus.WarnLevel},
		{name: "wrapped channel is closed", ackErr: fmt.Errorf("wrap: %w", amqp.ErrClosed), wantLevel: logrus.WarnLevel},
		{name: "other error", ackErr: errors.New("broken pipe"), wantLevel: logrus.ErrorLevel},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logged := new(logLevels)
			hooks := logrus.StandardLogger().ReplaceHooks(logrus.LevelHooks{})
			t.Cleanup(func() { logrus.StandardLogger().ReplaceHooks(hooks) })
			logrus.AddHook(logged)

			ch := &RabbitChannel{
				ctx:    context.Background(),
				cancel: make(chan bool, 1),
				tracer: otel.Tracer("test"),
			}
			availableThreads := make(chan bool, 1)

			delivery := amqp.Delivery{Acknowledger: acknowledger{err: tt.ackErr}}
			callback := func(context.Context, amqp.Delivery) error { return nil }
			ch.processDelivery(delivery, "test", 1, callback, availableThreads, func() {})

			logged.mu.Lock()
			got := append([]logrus.Level(nil), logged.levels...)
			logged.mu.Unlock()

			if len(got) != 1 || got[0] != tt.wantLevel {
				t.Errorf("logged levels = %v, want [%v]", got, tt.wantLevel)
			}
			if len(ch.cancel) != 0 {
				t.Error("failed ack must not cancel the channel")
			}
			if len(availableThreads) != 1 {
				t.Errorf("availableThreads len = %d, want 1", len(availableThreads))
			}
		})
	}
}

func TestHandleChannelClose(t *testing.T) {
	tests := []struct {
		name       string
		closed     bool
		err        *amqp.Error
		wantReconn bool
		wantCancel bool
	}{
		{name: "error triggers reconnect", err: &amqp.Error{Code: 500, Reason: "boom"}, wantReconn: true},
		{name: "nil error while open cancels", err: nil, wantCancel: true},
		{name: "ignored after Close", closed: true, err: &amqp.Error{Code: 500, Reason: "boom"}},
		{name: "nil error ignored after Close", closed: true, err: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ch := &RabbitChannel{
				cancel:          make(chan bool, 1),
				errorConnection: make(chan error, 1),
				reconnectDone:   make(chan struct{}),
			}
			ch.closed.Store(tt.closed)

			ch.handleChannelClose(tt.err)

			if got := len(ch.errorConnection) > 0; got != tt.wantReconn {
				t.Errorf("reconnect triggered = %v, want %v", got, tt.wantReconn)
			}
			if got := len(ch.cancel) > 0; got != tt.wantCancel {
				t.Errorf("cancel triggered = %v, want %v", got, tt.wantCancel)
			}
		})
	}
}

func TestNotifyErrorAfterReconnectExit(t *testing.T) {
	ch := &RabbitChannel{
		errorConnection: make(chan error),
		reconnectDone:   make(chan struct{}),
	}
	close(ch.reconnectDone)

	done := make(chan struct{})
	go func() {
		ch.notifyError(errors.New("late close"))
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("notifyError blocked after reconnect exited")
	}
}

package boltjobs

import (
	"bytes"
	"context"
	"encoding/gob"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/roadrunner-server/errors"
	bolt "go.etcd.io/bbolt"
	jprop "go.opentelemetry.io/contrib/propagators/jaeger"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

var _ jobs.Driver = (*Driver)(nil)

const (
	pluginName string = "boltdb"
	rrDB       string = "rr.db"

	PushBucket    string = "push"
	InQueueBucket string = "processing"
	DelayBucket   string = "delayed"

	tracerName string = "jobs"
)

type Configurer interface {
	// UnmarshalKey takes a single key and unmarshal it into a Struct.
	UnmarshalKey(name string, out any) error
	// Has checks if a config section exists.
	Has(name string) bool
}

type Driver struct {
	file        string
	permissions int64
	priority    int64
	prefetch    int
	tracer      trace.TracerProvider
	prop        propagation.TextMapPropagator

	db *bolt.DB

	bPool    sync.Pool
	log      *slog.Logger
	pq       jobs.Queue
	pipeline atomic.Pointer[jobs.Pipeline]

	listeners atomic.Uint32
	active    atomic.Uint64
	delayed   atomic.Uint64

	stopCh chan struct{}
}

func FromConfig(_ context.Context, tracer *sdktrace.TracerProvider, configKey string, log *slog.Logger, cfg Configurer, pipe jobs.Pipeline, pq jobs.Queue) (*Driver, error) {
	const op = errors.Op("init_boltdb_jobs")

	var localCfg config
	err := cfg.UnmarshalKey(configKey, &localCfg)
	if err != nil {
		return nil, errors.E(op, err)
	}

	var tp trace.TracerProvider = noop.NewTracerProvider()
	if tracer != nil {
		tp = tracer
	}

	prop := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}, jprop.Jaeger{})
	otel.SetTextMapPropagator(prop)

	localCfg.InitDefaults()
	db, err := bolt.Open(localCfg.File, os.FileMode(localCfg.Permissions), &bolt.Options{ //nolint:gosec
		Timeout: time.Second * 20,
	})
	if err != nil {
		return nil, errors.E(op, err)
	}

	err = create(db)
	if err != nil {
		return nil, errors.E(op, err)
	}

	dr := &Driver{
		tracer:      tp,
		prop:        prop,
		permissions: int64(localCfg.Permissions),
		file:        localCfg.File,
		priority:    localCfg.Priority,
		prefetch:    localCfg.Prefetch,

		bPool: sync.Pool{
			New: func() any {
				return new(bytes.Buffer)
			},
		},

		db:     db,
		log:    log,
		pq:     pq,
		stopCh: make(chan struct{}),
	}

	dr.pipeline.Store(&pipe)

	return dr, nil
}

func FromPipeline(_ context.Context, tracer *sdktrace.TracerProvider, pipeline jobs.Pipeline, log *slog.Logger, cfg Configurer, pq jobs.Queue) (*Driver, error) {
	const op = errors.Op("init_boltdb_jobs")

	var conf config
	err := cfg.UnmarshalKey(pluginName, &conf)
	if err != nil {
		return nil, errors.E(op, err)
	}

	var tp trace.TracerProvider = noop.NewTracerProvider()
	if tracer != nil {
		tp = tracer
	}

	prop := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}, jprop.Jaeger{})
	otel.SetTextMapPropagator(prop)

	var perm int64
	perm, err = strconv.ParseInt(pipeline.String(permissions, "0755"), 8, 32)
	if err != nil {
		log.Warn("failed to parse permissions, fallback to default 0755", "provided", pipeline.String(permissions, ""))
		perm = 493 // 0755
	}

	conf.InitDefaults()

	db, err := bolt.Open(pipeline.String(file, rrDB), os.FileMode(perm), &bolt.Options{ //nolint:gosec
		Timeout: time.Second * 20,
	})
	if err != nil {
		return nil, errors.E(op, err)
	}

	err = create(db)
	if err != nil {
		return nil, errors.E(op, err)
	}

	dr := &Driver{
		tracer:      tp,
		prop:        prop,
		file:        pipeline.String(file, rrDB),
		priority:    pipeline.Priority(),
		prefetch:    pipeline.Int(prefetch, 1000),
		permissions: perm,

		bPool: sync.Pool{New: func() any {
			return new(bytes.Buffer)
		}},

		db:     db,
		log:    log,
		pq:     pq,
		stopCh: make(chan struct{}),
	}

	dr.pipeline.Store(&pipeline)

	return dr, nil
}

func (d *Driver) Push(ctx context.Context, job jobs.Message) error {
	const op = errors.Op("boltdb_jobs_push")

	ctx, span := d.tracer.Tracer(tracerName).Start(ctx, "boltdb_push")
	defer span.End()

	err := d.db.Update(func(tx *bolt.Tx) error {
		item := fromJob(job)
		if span.IsRecording() {
			if item.headers == nil {
				item.headers = make(map[string][]string, 2)
			}
			d.prop.Inject(ctx, headerCarrier(item.headers))
		}
		buf := d.get()
		enc := gob.NewEncoder(buf)
		err := enc.Encode(item)
		if err != nil {
			d.put(buf)
			return errors.E(op, err)
		}

		value := make([]byte, buf.Len())
		copy(value, buf.Bytes())
		d.put(buf)

		if item.Options.Delay > 0 {
			b := tx.Bucket(strToBytes(DelayBucket))
			tKey := time.Now().UTC().Add(time.Second * time.Duration(item.Options.Delay)).Format(time.RFC3339)

			err = b.Put(strToBytes(tKey), value)
			if err != nil {
				return errors.E(op, err)
			}

			d.delayed.Add(1)

			return nil
		}

		b := tx.Bucket(strToBytes(PushBucket))
		err = b.Put(strToBytes(item.ID()), value)
		if err != nil {
			return errors.E(op, err)
		}

		d.active.Add(1)

		return nil
	})

	if err != nil {
		return errors.E(op, err)
	}

	return nil
}

func (d *Driver) Run(ctx context.Context, p jobs.Pipeline) error {
	const op = errors.Op("boltdb_run")
	start := time.Now().UTC()

	_, span := trace.SpanFromContext(ctx).TracerProvider().Tracer(tracerName).Start(ctx, "boltdb_run")
	defer span.End()

	pipe := *d.pipeline.Load()
	if pipe.Name() != p.Name() {
		return errors.E(op, errors.Errorf("no such pipeline registered: %s", pipe.Name()))
	}

	go d.listener() //nolint:gosec
	go d.delayedJobsListener()

	d.listeners.Add(1)
	d.log.Debug("pipeline was started", "driver", pipe.Driver(), "pipeline", pipe.Name(), "start", start, "elapsed", time.Since(start))
	return nil
}

func (d *Driver) Stop(ctx context.Context) error {
	start := time.Now().UTC()

	_, span := trace.SpanFromContext(ctx).TracerProvider().Tracer(tracerName).Start(ctx, "boltdb_stop")
	defer span.End()

	if d.listeners.Load() > 0 {
		d.stopCh <- struct{}{}
		d.stopCh <- struct{}{}
	}

	pipe := *d.pipeline.Load()

	_ = d.pq.Remove(pipe.Name())

	d.log.Debug("pipeline was stopped", "driver", pipe.Driver(), "pipeline", pipe.Name(), "start", start, "elapsed", time.Since(start))
	return d.db.Close()
}

func (d *Driver) Pause(ctx context.Context, p string) error {
	start := time.Now().UTC()

	_, span := trace.SpanFromContext(ctx).TracerProvider().Tracer(tracerName).Start(ctx, "boltdb_pause")
	defer span.End()

	pipe := *d.pipeline.Load()
	if pipe.Name() != p {
		return errors.Errorf("no such pipeline: %s", pipe.Name())
	}

	l := d.listeners.Load()
	if l == 0 {
		return errors.Str("no active listeners, nothing to pause")
	}

	d.stopCh <- struct{}{}
	d.stopCh <- struct{}{}

	d.listeners.Store(0)

	d.log.Debug("pipeline was paused", "driver", pipe.Driver(), "pipeline", pipe.Name(), "start", start, "elapsed", time.Since(start))

	return nil
}

func (d *Driver) Resume(ctx context.Context, p string) error {
	start := time.Now().UTC()

	_, span := trace.SpanFromContext(ctx).TracerProvider().Tracer(tracerName).Start(ctx, "boltdb_resume")
	defer span.End()

	pipe := *d.pipeline.Load()
	if pipe.Name() != p {
		return errors.Errorf("no such pipeline: %s", pipe.Name())
	}

	l := d.listeners.Load()
	if l == 1 {
		return errors.Str("boltdb listener is already in the active state")
	}

	go d.listener() //nolint:gosec
	go d.delayedJobsListener()

	d.listeners.Add(1)

	d.log.Debug("pipeline was resumed", "driver", pipe.Driver(), "pipeline", pipe.Name(), "start", start, "elapsed", time.Since(start))

	return nil
}

func (d *Driver) State(ctx context.Context) (*jobs.State, error) {
	pipe := *d.pipeline.Load()

	_, span := trace.SpanFromContext(ctx).TracerProvider().Tracer(tracerName).Start(ctx, "boltdb_state")
	defer span.End()

	return &jobs.State{
		Pipeline: pipe.Name(),
		Driver:   pipe.Driver(),
		Queue:    PushBucket,
		Priority: uint64(pipe.Priority()), //nolint:gosec
		Active:   int64(d.active.Load()),  //nolint:gosec
		Delayed:  int64(d.delayed.Load()), //nolint:gosec
		Ready:    d.listeners.Load() > 0,
	}, nil
}

// Private methods

func create(db *bolt.DB) error {
	err := db.Update(func(tx *bolt.Tx) error {
		const upOp = errors.Op("boltdb_plugin_update")
		_, err := tx.CreateBucketIfNotExists(strToBytes(DelayBucket))
		if err != nil {
			return errors.E(upOp, err)
		}

		_, err = tx.CreateBucketIfNotExists(strToBytes(PushBucket))
		if err != nil {
			return errors.E(upOp, err)
		}

		_, err = tx.CreateBucketIfNotExists(strToBytes(InQueueBucket))
		if err != nil {
			return errors.E(upOp, err)
		}

		inQb := tx.Bucket(strToBytes(InQueueBucket))
		pushB := tx.Bucket(strToBytes(PushBucket))

		// Collect all in-queue entries before any deletes: deleting the
		// current key mid-iteration shifts the underlying inode slice and
		// causes cursor.Next() to skip the next entry.
		type kv struct{ k, v []byte }
		var entries []kv
		cur := inQb.Cursor()
		for k, v := cur.First(); k != nil; k, v = cur.Next() {
			entries = append(entries, kv{
				k: append([]byte(nil), k...),
				v: append([]byte(nil), v...),
			})
		}
		for _, e := range entries {
			err = pushB.Put(e.k, e.v)
			if err != nil {
				return errors.E(upOp, err)
			}
			err = inQb.Delete(e.k)
			if err != nil {
				return errors.E(upOp, err)
			}
		}

		return nil
	})

	return err
}

func (d *Driver) get() *bytes.Buffer {
	return d.bPool.Get().(*bytes.Buffer)
}

func (d *Driver) put(b *bytes.Buffer) {
	b.Reset()
	d.bPool.Put(b)
}

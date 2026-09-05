package telemetry

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

var publishDurationBucketBounds = [...]time.Duration{
	time.Millisecond,
	5 * time.Millisecond,
	10 * time.Millisecond,
	50 * time.Millisecond,
	100 * time.Millisecond,
	500 * time.Millisecond,
}

const publishDurationBucketCount = len(publishDurationBucketBounds) + 1

type Registry struct {
	listeners sync.Map
	feibotMu  sync.Mutex
	feibot    map[string]FeibotHeartbeatSnapshot
}

type ListenerState int64

const (
	ListenerStateStarting ListenerState = iota
	ListenerStateRunning
	ListenerStateStopping
	ListenerStateStopped
	ListenerStateError
)

type ListenerCounters struct {
	ActiveConnections      atomic.Int64
	State                  atomic.Int64
	AcceptFailuresTotal    atomic.Int64
	ConnRejectedTotal      atomic.Int64
	ReceivedTotal          atomic.Int64
	ParseFailuresTotal     atomic.Int64
	PublishSuccessTotal    atomic.Int64
	PublishFailuresTotal   atomic.Int64
	PublishDurationCount   atomic.Int64
	PublishDurationNanos   atomic.Int64
	PublishDurationMax     atomic.Int64
	PublishDurationBuckets [publishDurationBucketCount]atomic.Int64
	QueueFullTotal         atomic.Int64
	AckSuccessTotal        atomic.Int64
	AckFailuresTotal       atomic.Int64
}

type ListenerSnapshot struct {
	Name                   string
	ActiveConnections      int64
	StateCode              int64
	StateName              string
	AcceptFailuresTotal    int64
	ConnRejectedTotal      int64
	ReceivedTotal          int64
	ParseFailuresTotal     int64
	PublishSuccessTotal    int64
	PublishFailuresTotal   int64
	PublishDurationCount   int64
	PublishDurationNanos   int64
	PublishDurationMax     int64
	PublishDurationBuckets [publishDurationBucketCount]int64
	QueueFullTotal         int64
	AckSuccessTotal        int64
	AckFailuresTotal       int64
}

type FeibotHeartbeat struct {
	DeviceCode         string
	Timestamp          time.Time
	BatteryPercent     int64
	TotalTagsRead      int64
	DifferentTagsRead  int64
	EventID            int64
	CmdID              int64
	Latitude           float64
	Longitude          float64
	Height             float64
	ReaderPower        [4]int64
	ReaderPowerValid   [4]bool
	ReaderWorking      [4]int64
	ReaderWorkingValid [4]bool
}

type FeibotHeartbeatSnapshot struct {
	Listener           string
	DeviceCode         string
	HeartbeatTotal     int64
	LastHeartbeatUnix  int64
	BatteryPercent     int64
	TotalTagsRead      int64
	DifferentTagsRead  int64
	EventID            int64
	CmdID              int64
	Latitude           float64
	Longitude          float64
	Height             float64
	ReaderPower        [4]int64
	ReaderPowerValid   [4]bool
	ReaderWorking      [4]int64
	ReaderWorkingValid [4]bool
}

func NewRegistry() *Registry {
	return &Registry{
		feibot: make(map[string]FeibotHeartbeatSnapshot),
	}
}

func (r *Registry) Listener(name string) *ListenerCounters {
	if r == nil {
		return nil
	}
	if value, ok := r.listeners.Load(name); ok {
		return value.(*ListenerCounters)
	}

	counters := &ListenerCounters{}
	actual, _ := r.listeners.LoadOrStore(name, counters)
	return actual.(*ListenerCounters)
}

func (c *ListenerCounters) SetState(state ListenerState) {
	if c == nil {
		return
	}
	c.State.Store(int64(state))
}

func (c *ListenerCounters) ObservePublishDuration(duration time.Duration) {
	if c == nil {
		return
	}
	nanos := duration.Nanoseconds()
	c.PublishDurationCount.Add(1)
	c.PublishDurationNanos.Add(nanos)
	c.PublishDurationBuckets[publishDurationBucketIndex(duration)].Add(1)
	for {
		current := c.PublishDurationMax.Load()
		if nanos <= current {
			return
		}
		if c.PublishDurationMax.CompareAndSwap(current, nanos) {
			return
		}
	}
}

func (r *Registry) Snapshot() []ListenerSnapshot {
	if r == nil {
		return nil
	}

	snapshots := make([]ListenerSnapshot, 0)
	r.listeners.Range(func(key, value any) bool {
		name, _ := key.(string)
		counters, _ := value.(*ListenerCounters)
		if counters == nil {
			return true
		}
		state := ListenerState(counters.State.Load())
		snapshots = append(snapshots, ListenerSnapshot{
			Name:                   name,
			ActiveConnections:      counters.ActiveConnections.Load(),
			StateCode:              int64(state),
			StateName:              state.String(),
			AcceptFailuresTotal:    counters.AcceptFailuresTotal.Load(),
			ConnRejectedTotal:      counters.ConnRejectedTotal.Load(),
			ReceivedTotal:          counters.ReceivedTotal.Load(),
			ParseFailuresTotal:     counters.ParseFailuresTotal.Load(),
			PublishSuccessTotal:    counters.PublishSuccessTotal.Load(),
			PublishFailuresTotal:   counters.PublishFailuresTotal.Load(),
			PublishDurationCount:   counters.PublishDurationCount.Load(),
			PublishDurationNanos:   counters.PublishDurationNanos.Load(),
			PublishDurationMax:     counters.PublishDurationMax.Load(),
			PublishDurationBuckets: snapshotBuckets(counters),
			QueueFullTotal:         counters.QueueFullTotal.Load(),
			AckSuccessTotal:        counters.AckSuccessTotal.Load(),
			AckFailuresTotal:       counters.AckFailuresTotal.Load(),
		})
		return true
	})

	sort.Slice(snapshots, func(i, j int) bool {
		return snapshots[i].Name < snapshots[j].Name
	})
	return snapshots
}

func (r *Registry) ObserveFeibotHeartbeat(listener string, heartbeat FeibotHeartbeat) {
	if r == nil || heartbeat.DeviceCode == "" {
		return
	}
	r.feibotMu.Lock()
	defer r.feibotMu.Unlock()
	if r.feibot == nil {
		r.feibot = make(map[string]FeibotHeartbeatSnapshot)
	}
	key := listener + "\x00" + heartbeat.DeviceCode
	snapshot := r.feibot[key]
	snapshot.Listener = listener
	snapshot.DeviceCode = heartbeat.DeviceCode
	snapshot.HeartbeatTotal++
	snapshot.LastHeartbeatUnix = heartbeat.Timestamp.Unix()
	snapshot.BatteryPercent = heartbeat.BatteryPercent
	snapshot.TotalTagsRead = heartbeat.TotalTagsRead
	snapshot.DifferentTagsRead = heartbeat.DifferentTagsRead
	snapshot.EventID = heartbeat.EventID
	snapshot.CmdID = heartbeat.CmdID
	snapshot.Latitude = heartbeat.Latitude
	snapshot.Longitude = heartbeat.Longitude
	snapshot.Height = heartbeat.Height
	snapshot.ReaderPower = heartbeat.ReaderPower
	snapshot.ReaderPowerValid = heartbeat.ReaderPowerValid
	snapshot.ReaderWorking = heartbeat.ReaderWorking
	snapshot.ReaderWorkingValid = heartbeat.ReaderWorkingValid
	r.feibot[key] = snapshot
}

func (r *Registry) FeibotSnapshots() []FeibotHeartbeatSnapshot {
	if r == nil {
		return nil
	}
	r.feibotMu.Lock()
	defer r.feibotMu.Unlock()
	snapshots := make([]FeibotHeartbeatSnapshot, 0, len(r.feibot))
	for _, snapshot := range r.feibot {
		snapshots = append(snapshots, snapshot)
	}
	sort.Slice(snapshots, func(i, j int) bool {
		if snapshots[i].Listener == snapshots[j].Listener {
			return snapshots[i].DeviceCode < snapshots[j].DeviceCode
		}
		return snapshots[i].Listener < snapshots[j].Listener
	})
	return snapshots
}

func PublishDurationBucketBounds() []time.Duration {
	bounds := make([]time.Duration, len(publishDurationBucketBounds))
	copy(bounds, publishDurationBucketBounds[:])
	return bounds
}

func (s ListenerState) String() string {
	switch s {
	case ListenerStateStarting:
		return "starting"
	case ListenerStateRunning:
		return "running"
	case ListenerStateStopping:
		return "stopping"
	case ListenerStateStopped:
		return "stopped"
	case ListenerStateError:
		return "error"
	default:
		return "unknown"
	}
}

func snapshotBuckets(counters *ListenerCounters) [publishDurationBucketCount]int64 {
	var buckets [publishDurationBucketCount]int64
	if counters == nil {
		return buckets
	}
	for i := range buckets {
		buckets[i] = counters.PublishDurationBuckets[i].Load()
	}
	return buckets
}

func publishDurationBucketIndex(duration time.Duration) int {
	for i, bound := range publishDurationBucketBounds {
		if duration <= bound {
			return i
		}
	}
	return len(publishDurationBucketBounds)
}

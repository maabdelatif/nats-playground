package demo

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var storeDemos = []Demo{
	{Group: storeGroup, Name: "kv", Summary: "Key/value store: history, compare-and-set, watch, per-key TTL.", Run: kv},
	{Group: storeGroup, Name: "object", Summary: "Object store: files of any size, chunked and checksummed.", Run: object},
}

func kv(e *Env) {
	_, js := e.JetStream()
	_ = js.DeleteKeyValue(e, "DEMO_KV")
	e.Step("Create a bucket that keeps 5 revisions per key")
	// The server raises per-key TTLs to at least LimitMarkerTTL, so keep it short.
	b := must(js.CreateKeyValue(e, jetstream.KeyValueConfig{Bucket: "DEMO_KV", History: 5, LimitMarkerTTL: time.Second}))
	e.Defer(func() { _ = js.DeleteKeyValue(context.Background(), "DEMO_KV") })

	e.Step("Watch app.> in the background of everything below")
	w := must(b.Watch(e, "app.>", jetstream.UpdatesOnly()))
	defer w.Stop()

	e.Step("Put, get, history")
	must(b.PutString(e, "app.color", "red"))
	rev := must(b.PutString(e, "app.color", "blue"))
	cur := must(b.Get(e, "app.color"))
	e.Expect(string(cur.Value()) == "blue" && cur.Revision() == rev, "app.color=%s at revision %d", cur.Value(), cur.Revision())
	e.Expect(len(must(b.History(e, "app.color"))) == 2, "history has both values")

	e.Step("Compare-and-set")
	must(b.Update(e, "app.color", []byte("green"), rev))
	_, err := b.Update(e, "app.color", []byte("pink"), rev)
	e.Expect(err != nil, "a writer with a stale revision loses: %v", err)
	_, err = b.Create(e, "app.color", nil)
	e.Expect(errors.Is(err, jetstream.ErrKeyExists), "Create only works for new keys: %v", err)

	e.Step("Delete keeps history, Purge drops it")
	check(b.Delete(e, "app.color"))
	_, err = b.Get(e, "app.color")
	e.Expect(errors.Is(err, jetstream.ErrKeyNotFound), "get after delete: %v", err)

	e.Step("What the watcher saw")
	for range 4 {
		select {
		case u := <-w.Updates():
			e.Say("rev %d  %-18s %s=%s", u.Revision(), u.Operation(), u.Key(), u.Value())
		case <-time.After(3 * time.Second):
			check(errors.New("watch timed out"))
		}
	}

	e.Step("A key with its own 1s TTL: a simple lock or session")
	must(b.Create(e, "lock", []byte("me"), jetstream.KeyTTL(time.Second)))
	expired := waitFor(5*time.Second, func() bool {
		_, err := b.Get(e, "lock")
		return errors.Is(err, jetstream.ErrKeyNotFound)
	})
	e.Expect(expired, "the lock released itself")
}

func object(e *Env) {
	_, js := e.JetStream()
	_ = js.DeleteObjectStore(e, "DEMO_OBJ")
	b := must(js.CreateObjectStore(e, jetstream.ObjectStoreConfig{Bucket: "DEMO_OBJ"}))
	e.Defer(func() { _ = js.DeleteObjectStore(context.Background(), "DEMO_OBJ") })

	e.Step("Store 1 MiB with metadata (larger than a NATS message can be)")
	data := make([]byte, 1<<20+1)
	must(rand.Read(data))
	info := must(b.Put(e, jetstream.ObjectMeta{
		Name: "firmware.bin", Description: "random bytes",
		Headers: nats.Header{"Version": {"1.2.3"}},
	}, bytes.NewReader(data)))
	e.Say("%s: %d bytes in %d chunks, %s", info.Name, info.Size, info.Chunks, info.Digest)
	e.Expect(info.Chunks > 1, "the object was split into %d messages", info.Chunks)

	e.Step("Read it back; the digest is verified on the way")
	e.Expect(bytes.Equal(must(b.GetBytes(e, "firmware.bin")), data), "content is identical")

	e.Step("Link another name to it")
	must(b.AddLink(e, "latest.bin", info))
	e.Expect(len(must(b.GetBytes(e, "latest.bin"))) == len(data), "latest.bin resolves to firmware.bin")
	e.Say("%d entries in the bucket", len(must(b.List(e))))

	e.Step("Seal the bucket")
	check(b.Seal(e))
	_, err := b.PutString(e, "more", "x")
	e.Expect(err != nil, "a sealed bucket is read-only: %v", err)
}

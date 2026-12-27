package cli

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"
)

func kvCmd() *cobra.Command {
	// on builds a command operating on an existing bucket (its first argument).
	on := func(use, short string, nargs int, f func(context.Context, jetstream.KeyValue, []string) error) *cobra.Command {
		return &cobra.Command{Use: use, Short: short, Args: cobra.ExactArgs(nargs),
			RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
				b, err := js.KeyValue(ctx, args[0])
				if err != nil {
					return err
				}
				return f(ctx, b, args[1:])
			})}
	}
	show := func(e jetstream.KeyValueEntry) {
		fmt.Printf("rev=%-5d %-18s %s = %s\n", e.Revision(), e.Operation(), e.Key(), e.Value())
	}

	var history uint8
	var ttl time.Duration
	add := &cobra.Command{Use: "add <bucket>", Short: "Create or update a bucket", Args: cobra.ExactArgs(1),
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			// The server raises per-key TTLs to at least LimitMarkerTTL, so keep it
			// at the minimum to make `kv create --ttl 1s` behave as expected.
			_, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
				Bucket: args[0], History: history, TTL: ttl, LimitMarkerTTL: time.Second})
			return err
		})}
	add.Flags().Uint8Var(&history, "history", 5, "revisions kept per key (1-64)")
	add.Flags().DurationVar(&ttl, "ttl", 0, "expire all keys after this long")

	put := on("put <bucket> <key> <value>", "Set a key", 3, func(ctx context.Context, b jetstream.KeyValue, a []string) error {
		rev, err := b.PutString(ctx, a[0], a[1])
		if err == nil {
			fmt.Println("revision", rev)
		}
		return err
	})
	var keyTTL time.Duration
	create := on("create <bucket> <key> <value>", "Set a key only if it does not exist", 3, func(ctx context.Context, b jetstream.KeyValue, a []string) error {
		var opts []jetstream.KVCreateOpt
		if keyTTL > 0 {
			opts = append(opts, jetstream.KeyTTL(keyTTL))
		}
		rev, err := b.Create(ctx, a[0], []byte(a[1]), opts...)
		if err == nil {
			fmt.Println("revision", rev)
		}
		return err
	})
	create.Flags().DurationVar(&keyTTL, "ttl", 0, "expire this key (1s or more)")
	update := on("update <bucket> <key> <value> <revision>", "Compare-and-set", 4, func(ctx context.Context, b jetstream.KeyValue, a []string) error {
		rev, err := strconv.ParseUint(a[2], 10, 64)
		if err != nil {
			return err
		}
		if rev, err = b.Update(ctx, a[0], []byte(a[1]), rev); err == nil {
			fmt.Println("revision", rev)
		}
		return err
	})
	get := on("get <bucket> <key>", "Read a key", 2, func(ctx context.Context, b jetstream.KeyValue, a []string) error {
		e, err := b.Get(ctx, a[0])
		if err == nil {
			show(e)
		}
		return err
	})
	hist := on("history <bucket> <key>", "Show all kept revisions", 2, func(ctx context.Context, b jetstream.KeyValue, a []string) error {
		es, err := b.History(ctx, a[0])
		for _, e := range es {
			show(e)
		}
		return err
	})
	keys := on("keys <bucket>", "List keys", 1, func(ctx context.Context, b jetstream.KeyValue, _ []string) error {
		ks, err := b.Keys(ctx)
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil
		}
		for _, k := range ks {
			fmt.Println(k)
		}
		return err
	})
	watch := on("watch <bucket> <pattern>", "Follow changes; pattern may use * and >", 2, func(ctx context.Context, b jetstream.KeyValue, a []string) error {
		w, err := b.Watch(ctx, a[0])
		if err != nil {
			return err
		}
		defer w.Stop()
		for {
			select {
			case e, ok := <-w.Updates():
				if !ok {
					return nil
				}
				if e == nil {
					fmt.Println("-- up to date, waiting for changes (Ctrl-C to stop) --")
					continue
				}
				show(e)
			case <-ctx.Done():
				return nil
			}
		}
	})
	del := on("del <bucket> <key>", "Delete a key, keep its history", 2, func(ctx context.Context, b jetstream.KeyValue, a []string) error {
		return b.Delete(ctx, a[0])
	})
	purge := on("purge <bucket> <key>", "Delete a key and its history", 2, func(ctx context.Context, b jetstream.KeyValue, a []string) error {
		return b.Purge(ctx, a[0])
	})
	ls := &cobra.Command{Use: "ls", Short: "List buckets", Args: cobra.NoArgs,
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, _ []string) error {
			l := js.KeyValueStores(ctx)
			for s := range l.Status() {
				fmt.Printf("%-20s %d values, history %d, ttl %v\n", s.Bucket(), s.Values(), s.History(), s.TTL())
			}
			return l.Error()
		})}
	rm := &cobra.Command{Use: "rm <bucket>", Short: "Delete a bucket", Args: cobra.ExactArgs(1),
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			return js.DeleteKeyValue(ctx, args[0])
		})}
	return group("kv", "Key/value store", add, put, get, create, update, hist, keys, watch, del, purge, ls, rm)
}

func objectCmd() *cobra.Command {
	on := func(use, short string, args cobra.PositionalArgs, f func(context.Context, jetstream.ObjectStore, []string) error) *cobra.Command {
		return &cobra.Command{Use: use, Short: short, Args: args,
			RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
				b, err := js.ObjectStore(ctx, args[0])
				if err != nil {
					return err
				}
				return f(ctx, b, args[1:])
			})}
	}
	add := &cobra.Command{Use: "add <bucket>", Short: "Create a bucket", Args: cobra.ExactArgs(1),
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			_, err := js.CreateOrUpdateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: args[0]})
			return err
		})}
	put := on("put <bucket> <file>", "Upload a file", cobra.ExactArgs(2), func(ctx context.Context, b jetstream.ObjectStore, a []string) error {
		i, err := b.PutFile(ctx, a[0])
		if err == nil {
			fmt.Printf("stored %s: %d bytes, %d chunks, %s\n", i.Name, i.Size, i.Chunks, i.Digest)
		}
		return err
	})
	get := on("get <bucket> <name> [file]", "Download an object (default file: its base name)", cobra.RangeArgs(2, 3), func(ctx context.Context, b jetstream.ObjectStore, a []string) error {
		dst := filepath.Base(a[0])
		if len(a) == 2 {
			dst = a[1]
		}
		if err := b.GetFile(ctx, a[0], dst); err != nil {
			return err
		}
		fmt.Println("wrote", dst)
		return nil
	})
	ls := on("ls <bucket>", "List objects", cobra.ExactArgs(1), func(ctx context.Context, b jetstream.ObjectStore, _ []string) error {
		is, err := b.List(ctx)
		if errors.Is(err, jetstream.ErrNoObjectsFound) {
			return nil
		}
		for _, i := range is {
			fmt.Printf("%10d  %s  %s\n", i.Size, i.ModTime.Local().Format(time.DateTime), i.Name)
		}
		return err
	})
	del := on("del <bucket> <name>", "Delete an object", cobra.ExactArgs(2), func(ctx context.Context, b jetstream.ObjectStore, a []string) error {
		return b.Delete(ctx, a[0])
	})
	rm := &cobra.Command{Use: "rm <bucket>", Short: "Delete a bucket", Args: cobra.ExactArgs(1),
		RunE: withJS(func(ctx context.Context, js jetstream.JetStream, args []string) error {
			return js.DeleteObjectStore(ctx, args[0])
		})}
	return group("object", "Object store for files of any size", add, put, get, ls, del, rm)
}

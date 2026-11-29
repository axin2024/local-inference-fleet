package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/agent"
	"github.com/axin2024/local-inference-fleet/internal/api"
	"github.com/axin2024/local-inference-fleet/internal/engine"
	"github.com/axin2024/local-inference-fleet/internal/fleet"
	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

var (
	version  = "dev"
	revision = "local"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" {
		fmt.Println(`Local Inference Fleet
  migrate [-steps 1]           Apply the MySQL schema.
  fair-group -file config.json Configure weighted admission as a platform operator.
  provision [options]          Create scoped bearer credentials.
  node-key [options]            Derive the dispatch secret for one node.
  secret                        Generate a random 32-byte hexadecimal secret.
  manifest [options]            Hash the specified files in an offline model package.
  import [options]              Verify and register an offline model package.
  serve [options]               Run the registry, admission gateway and workbench.
  node [options]                Run an inference node and its llama-server processes.
  version                       Print the application version.`)
		return nil
	}
	name, args := args[0], args[1:]
	switch name {
	case "version":
		fmt.Printf("%s (%s)\n", version, revision)
		return nil
	case "secret":
		value := make([]byte, 32)
		rand.Read(value)
		fmt.Println(hex.EncodeToString(value))
		return nil
	case "node-key":
		flags := flag.NewFlagSet(name, flag.ContinueOnError)
		tenant := flags.String("tenant", "", "tenant identity")
		node := flags.String("id", "", "node identity")
		if err := parse(flags, args); err != nil {
			return err
		}
		master, err := engine.Secret(os.Getenv("FLEET_DISPATCH_KEY"))
		if err != nil || !warehouse.ValidID(*node) || !warehouse.ValidID(*tenant) {
			return errors.New("provide a valid dispatch secret, tenant and node identity")
		}
		fmt.Println(hex.EncodeToString(engine.NodeKey(master, *tenant, *node)))
		return nil
	case "migrate":
		flags := flag.NewFlagSet(name, flag.ContinueOnError)
		steps := flags.Int("steps", 0, "positive number of migrations, or zero for all")
		if err := parse(flags, args); err != nil {
			return err
		}
		if *steps < 0 {
			return fleet.ErrInvalid
		}
		return fleet.Migrate(os.Getenv("FLEET_MYSQL_DSN"), *steps)
	case "provision":
		return provision(ctx, args)
	case "fair-group":
		return fairGroup(ctx, args)
	case "manifest":
		return manifest(ctx, args)
	case "import":
		return importPackage(ctx, args)
	case "serve":
		return serve(ctx, args)
	case "node":
		return startNode(ctx, args)
	default:
		return fmt.Errorf("unknown command %q", name)
	}
}

func parse(flags *flag.FlagSet, args []string) error {
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	return nil
}

func fairGroup(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("fair-group", flag.ContinueOnError)
	path := flags.String("file", "", "JSON configuration for one fairness group")
	if err := parse(flags, args); err != nil {
		return err
	}
	file, err := os.Open(*path)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > 32<<10 {
		return fleet.ErrInvalid
	}
	var input fleet.FairGroup
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil || !errors.Is(decoder.Decode(new(any)), io.EOF) {
		return fleet.ErrInvalid
	}
	store, err := fleet.Open(ctx, os.Getenv("FLEET_MYSQL_DSN"))
	if err != nil {
		return err
	}
	defer store.Close()
	return store.ConfigureFairGroup(ctx, input)
}

func provision(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("provision", flag.ContinueOnError)
	tenant := flags.String("tenant", "", "tenant identity")
	actor := flags.String("actor", "", "credential holder")
	role := flags.String("role", "", "admin, operator, application or node")
	hours := flags.Int("hours", 4, "credential lifetime in hours")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *hours < 1 || *hours > 744 {
		return fleet.ErrInvalid
	}
	store, err := fleet.Open(ctx, os.Getenv("FLEET_MYSQL_DSN"))
	if err != nil {
		return err
	}
	defer store.Close()
	grant, err := store.Provision(ctx, fleet.Identity{Tenant: *tenant, Actor: *actor, Role: *role}, time.Duration(*hours)*time.Hour)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(grant)
}

func manifest(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("manifest", flag.ContinueOnError)
	var input warehouse.Manifest
	input.Schema = 1
	directory := flags.String("dir", "", "source folder")
	files := flags.String("files", "model.gguf", "comma-separated filenames to include")
	flags.StringVar(&input.Model, "model", "", "model family identifier")
	flags.StringVar(&input.Version, "version", "", "model version identifier")
	flags.StringVar(&input.License, "license", "", "upstream model license identifier")
	flags.StringVar(&input.Quantization, "quantization", "", "weight quantization")
	flags.StringVar(&input.Entry, "entry", "model.gguf", "model entry filename")
	flags.IntVar(&input.MaxContext, "context", 2048, "maximum context per slot")
	flags.BoolVar(&input.Resources.CPUAllowed, "cpu-allowed", false, "model is allowed on CPU nodes")
	flags.Int64Var(&input.Resources.RAMBytes, "ram", 0, "reserved host memory in bytes")
	flags.Int64Var(&input.Resources.VRAMBytes, "vram", 0, "reserved VRAM in bytes")
	flags.Int64Var(&input.Resources.KVPerToken, "kv-per-token", 0, "KV reservation per token in bytes")
	flags.IntVar(&input.Resources.Slots, "slots", 1, "parallel requests")
	flags.StringVar(&input.Health.Prompt, "probe-prompt", "", "synthetic readiness prompt")
	flags.StringVar(&input.Health.Contains, "probe-expect", "", "text required in readiness output")
	flags.IntVar(&input.Health.TimeoutMS, "probe-timeout-ms", 20000, "maximum readiness completion time")
	if err := parse(flags, args); err != nil {
		return err
	}
	result, err := warehouse.Describe(ctx, *directory, input, strings.Split(*files, ","))
	if err != nil {
		return err
	}
	_, encoded, err := result.Digest()
	if err == nil {
		_, err = fmt.Fprintln(os.Stdout, string(encoded))
	}
	return err
}

func importPackage(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("import", flag.ContinueOnError)
	source := flags.String("dir", "", "source folder including manifest.json")
	registry := flags.String("registry", ".local/registry", "durable model registry folder")
	license := flags.String("accept-license", "", "explicit upstream license acknowledgement")
	bytes := flags.Int64("free-bytes", 128<<30, "maximum bytes allowed for this import")
	if err := parse(flags, args); err != nil {
		return err
	}
	store, err := fleet.Open(ctx, os.Getenv("FLEET_MYSQL_DSN"))
	if err != nil {
		return err
	}
	defer store.Close()
	identity, err := store.Identify(ctx, os.Getenv("FLEET_TOKEN"))
	if err != nil || !identity.Can() {
		return fleet.ErrDenied
	}
	storage, err := warehouse.OpenStore(*registry)
	if err != nil {
		return err
	}
	defer storage.Close()
	value, progress, err := storage.Import(ctx, *source, *license, *bytes)
	if err != nil {
		return err
	}
	entry, err := store.RegisterImportedPack(ctx, identity, value, progress)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		Pack     fleet.Pack         `json:"pack"`
		Progress warehouse.Progress `json:"progress"`
	}{entry, progress})
}

type listenerFlags struct {
	address string
	cert    string
	key     string
}

func listenFlags(flags *flag.FlagSet, address string) *listenerFlags {
	var value listenerFlags
	flags.StringVar(&value.address, "listen", address, "listen address")
	flags.StringVar(&value.cert, "tls-cert", "", "PEM certificate file")
	flags.StringVar(&value.key, "tls-key", "", "PEM private key file")
	return &value
}

func serve(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	listen := listenFlags(flags, "127.0.0.1:8084")
	registry := flags.String("registry", ".local/registry", "durable model registry folder")
	if err := parse(flags, args); err != nil {
		return err
	}
	master, err := engine.Secret(os.Getenv("FLEET_DISPATCH_KEY"))
	if err != nil {
		return err
	}
	store, err := fleet.Open(ctx, os.Getenv("FLEET_MYSQL_DSN"))
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.Ready(ctx); err != nil {
		return errors.New("apply the fleet database migrations")
	}
	warehouseStore, err := warehouse.OpenStore(*registry)
	if err != nil {
		return err
	}
	defer warehouseStore.Close()
	background, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		ticker := time.NewTicker(4 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-background.Done():
				return
			case <-ticker.C:
				ops, complete := context.WithTimeout(background, 10*time.Second)
				if err := store.ReapExpired(ops); err != nil && ops.Err() == nil {
					slog.Warn("could not reconcile expired inference requests")
				}
				complete()
			}
		}
	}()
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-background.Done():
				return
			case at := <-ticker.C:
				ops, complete := context.WithTimeout(background, 4*time.Second)
				if err := store.ReconcilePools(ops, at.Truncate(time.Second)); err != nil && ops.Err() == nil {
					slog.Warn("could not reconcile capacity pools", "error", err)
				}
				complete()
			}
		}
	}()
	return httpService(ctx, *listen, api.New(store, warehouseStore, master).Handler())
}

func startNode(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("node", flag.ContinueOnError)
	listen := listenFlags(flags, "127.0.0.1:8085")
	var config agent.Config
	flags.StringVar(&config.Tenant, "tenant", "", "tenant identity")
	flags.StringVar(&config.ID, "id", "", "node identity")
	flags.Uint64Var(&config.Epoch, "epoch", 1, "registered node generation")
	flags.StringVar(&config.Authority, "authority", "http://127.0.0.1:8084", "control plane origin")
	flags.StringVar(&config.CachePath, "cache", ".local/cache", "node-owned cache folder")
	flags.StringVar(&config.Binary, "engine", "llama-server", "path to llama-server")
	flags.IntVar(&config.Threads, "threads", 2, "CPU threads per inference process")
	flags.StringVar(&config.Hardware.Engine, "engine-version", "llama.cpp", "reported engine version")
	flags.StringVar(&config.Hardware.Device, "device", "CPU", "device label")
	flags.BoolVar(&config.Hardware.CUDA, "cuda", false, "GPU offload is available")
	flags.Int64Var(&config.Hardware.RAM, "ram", 0, "node's managed host RAM bytes")
	flags.Int64Var(&config.Hardware.VRAM, "vram", 0, "node's managed VRAM bytes")
	flags.Int64Var(&config.DiskLimit, "disk-limit", 0, "optional lower cache budget for testing")
	flags.Int64Var(&config.DiskReserve, "disk-reserve", 0, "minimum filesystem free bytes to preserve when staging models")
	if err := parse(flags, args); err != nil {
		return err
	}
	config.Token = os.Getenv("FLEET_NODE_TOKEN")
	var err error
	config.DispatchKey, err = engine.Secret(os.Getenv("FLEET_NODE_DISPATCH_KEY"))
	if err != nil {
		return err
	}
	agentCtx, stop := context.WithCancel(ctx)
	defer stop()
	node, err := agent.New(agentCtx, config, slog.Default())
	if err != nil {
		return err
	}
	defer node.Close()
	finished := make(chan error, 1)
	go func() {
		finished <- node.Run(agentCtx)
		stop()
	}()
	serveErr := httpService(agentCtx, *listen, node.Handler())
	stop()
	return errors.Join(serveErr, <-finished)
}

func httpService(ctx context.Context, config listenerFlags, handler http.Handler) error {
	host, _, err := net.SplitHostPort(config.address)
	if err != nil {
		return err
	}
	ip := net.ParseIP(host)
	tls := config.cert != "" && config.key != ""
	if !tls && (ip == nil || !ip.IsLoopback() || config.cert != "" || config.key != "") {
		return errors.New("plaintext HTTP must bind to a numeric loopback address; provide both TLS files for other listeners")
	}
	if tls {
		config.cert, err = filepath.Abs(config.cert)
		if err != nil {
			return err
		}
	}
	listener, err := net.Listen("tcp", config.address)
	if err != nil {
		return err
	}
	defer listener.Close()
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 4 * time.Second, ReadTimeout: 15 * time.Second,
		WriteTimeout: 4 * time.Minute, IdleTimeout: 50 * time.Second, MaxHeaderBytes: 32 << 10}
	go func() {
		<-ctx.Done()
		finish, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		if err := server.Shutdown(finish); err != nil {
			_ = server.Close()
		}
	}()
	slog.Info("http service listening", "address", listener.Addr(), "tls", tls)
	if tls {
		err = server.ServeTLS(listener, config.cert, config.key)
	} else {
		err = server.Serve(listener)
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

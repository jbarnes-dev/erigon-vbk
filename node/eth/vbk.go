package eth

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/vbkarchive"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonrpc"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// The local client only exposes the four reads used by finality and recovery.
// Check the actual forkchoice hash before resolving a finalized number.
type archiveSource struct {
	db     kv.TemporalRoDB
	reader dbservices.FullBlockReader
	native interface {
		GetProof(context.Context, common.Address, jsonrpc.StorageKeys, *rpc.BlockNumberOrHash) (*accounts.AccProofResult, error)
	}
}

type archiveService struct {
	path     string
	port     int
	logger   log.Logger
	capture  stagedsync.CaptureSlot
	source   archiveSource
	debug    *jsonrpc.DebugAPIImpl
	proof    *jsonrpc.APIImpl
	db       kv.RwDB
	server   *rpc.Server
	client   *rpc.Client
	cancel   context.CancelFunc
	stopHTTP func()
	wg       sync.WaitGroup
	calls    sync.Mutex
	closed   bool
	mu       sync.Mutex
	last     archivePoll
}

func validateArchiveFlags(cfg *ethconfig.Config) error {
	if cfg.VBKArchive == "" && cfg.VBKProofPort == 0 {
		return nil
	}
	if !filepath.IsAbs(cfg.VBKArchive) || cfg.VBKProofPort < 1 || cfg.VBKProofPort > 65535 {
		return errors.New("require absolute --vbk.archive and --vbk.proof.port 1..65535")
	}
	return nil
}

func configureArchive(cfg *ethconfig.Config, network *chain.Config, genesis common.Hash, logger log.Logger) (*archiveService, error) {
	if err := validateArchiveFlags(cfg); err != nil {
		return nil, err
	}
	if cfg.VBKArchive == "" {
		return nil, nil
	}
	if network == nil || network.ChainID == nil || !network.ChainID.Eq(chainspec.Mainnet.Config.ChainID) || genesis != chainspec.Mainnet.GenesisHash {
		return nil, errors.New("VBK archive requires Ethereum mainnet")
	}
	return &archiveService{path: cfg.VBKArchive, port: cfg.VBKProofPort, logger: logger}, nil
}

func (s *archiveService) slot() *stagedsync.CaptureSlot {
	if s == nil {
		return nil
	}
	return &s.capture
}

type archiveReads struct{ s *archiveService }

func (a archiveReads) ChainId() hexutil.Uint64 { return 1 } // checked at configuration
func (a archiveReads) GetHeaderByNumber(ctx context.Context, tag rpc.BlockNumber) (vbkarchive.Header, error) {
	a.s.calls.Lock()
	defer a.s.calls.Unlock()
	var h vbkarchive.Header
	if a.s.closed {
		return h, context.Canceled
	}
	src := a.s.source
	tx, err := src.db.BeginTemporalRo(ctx)
	if err != nil {
		return h, err
	}
	defer tx.Rollback()
	var n uint64
	var hash common.Hash
	var ok bool
	switch {
	case tag == rpc.FinalizedBlockNumber:
		hash = rawdb.ReadForkchoiceFinalized(tx)
		if hash == (common.Hash{}) {
			return h, errors.New("missing finalized hash")
		}
		n, _, ok, err = rpchelper.CanonicalBlockNumberByHash(ctx, hash, tx, src.reader)
	case tag >= 0:
		n = uint64(tag)
		hash, ok, err = src.reader.CanonicalHash(ctx, tx, n)
	default:
		return h, errors.New("unsupported finality tag")
	}
	if err != nil {
		return h, err
	}
	if !ok {
		return h, errors.New("noncanonical archive header")
	}
	if execErr := rpchelper.CheckBlockExecuted(tx, n); execErr != nil {
		return h, execErr
	}
	header, err := src.reader.Header(ctx, tx, hash, n)
	if err != nil {
		return h, err
	}
	if header == nil || !header.Number.IsUint64() || header.Number.Uint64() != n || types.RlpHash(header) != hash {
		return h, fmt.Errorf("invalid archive header at %d", n)
	}
	return vbkarchive.Header{Number: hexutil.Uint64(n), Hash: hash, ParentHash: header.ParentHash, StateRoot: header.Root}, nil
}

func (a archiveReads) GetProof(ctx context.Context, address common.Address, keys jsonrpc.StorageKeys, block *rpc.BlockNumberOrHash) (*accounts.AccProofResult, error) {
	a.s.calls.Lock()
	defer a.s.calls.Unlock()
	if a.s.closed {
		return nil, context.Canceled
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return a.s.source.native.GetProof(ctx, address, keys, block)
}

func (a archiveReads) StorageRangeAt(ctx context.Context, hash common.Hash, index uint64, address common.Address, key hexutil.Bytes, limit int) (jsonrpc.StorageRangeResult, error) {
	a.s.calls.Lock()
	defer a.s.calls.Unlock()
	if a.s.closed {
		return jsonrpc.StorageRangeResult{}, context.Canceled
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return a.s.debug.StorageRangeAt(ctx, hash, index, address, key, limit)
}

func (s *archiveService) start(parent context.Context) (err error) {
	if _, err = os.Stat(filepath.Join(s.path, "vbk-mainnet-v1", "mdbx.dat")); err != nil {
		return fmt.Errorf("bootstrapped archive required: %w", err)
	}
	s.db, err = vbkarchive.OpenExclusive(parent, s.path)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			s.stop()
		}
	}()
	ctx, cancel := context.WithCancel(parent)
	s.cancel = cancel
	s.server = rpc.NewServer(1, false, false, false, s.logger, 0)
	for _, namespace := range []string{"eth", "debug"} {
		if registerErr := s.server.RegisterName(namespace, archiveReads{s}); registerErr != nil {
			return registerErr
		}
	}
	s.client = rpc.DialInProcWithContext(ctx, s.server, s.logger)
	s.last.State = "starting"
	check, done := context.WithTimeout(ctx, 30*time.Second)
	defer done()
	if _, err = vbkarchive.Health(check, s.db, s.client, 4096); err != nil && !errors.Is(err, vbkarchive.ErrCaptureGap) {
		return err
	}
	// Complete an interrupted publication before admitting siblings.
	recovery, err := vbkarchive.InspectRecovery(check, s.db)
	if err != nil {
		return err
	}
	if recovery.SavedNextHash != nil {
		next, e := vbkarchive.Advance(check, s.db, s.client, 1)
		if e != nil {
			return e
		}
		if next != recovery.NextHeight {
			return errors.New("saved successor is not finalized")
		}
	}
	if startErr := s.capture.Start(s.db, s.client); startErr != nil {
		return startErr
	}
	s.stopHTTP, err = jsonrpc.StartArchiveRPC(ctx, s.port, s.proof, s.db, archiveMonitor{s}, s.logger)
	if err != nil {
		return err
	}
	s.wg.Go(func() {
		ticker := time.NewTicker(12 * time.Second)
		defer ticker.Stop()
		for {
			s.poll(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	})
	s.logger.Info("VBK capture enabled", "loopbackPort", s.port)
	return nil
}

type archivePoll struct {
	Time       int64  `json:"lastPollUnix"`
	State      string `json:"state"`
	Checkpoint uint64 `json:"checkpoint"`
	Finalized  uint64 `json:"finalized"`
}
type (
	archiveMonitor struct{ s *archiveService }
	archiveStatus  struct {
		archivePoll
		Pending      uint64 `json:"pending"`
		PendingFull  bool   `json:"pendingFull"`
		WriterFailed bool   `json:"writerFailed"`
	}
)

func (m archiveMonitor) Status(ctx context.Context) (archiveStatus, error) {
	m.s.mu.Lock()
	last := m.s.last
	m.s.mu.Unlock()
	r, err := vbkarchive.InspectRecovery(ctx, m.s.db)
	if err != nil {
		return archiveStatus{}, errors.New("archive inspection failed")
	}
	last.Checkpoint = r.Checkpoint
	return archiveStatus{last, r.Pending, r.PendingFull, m.s.capture.Err() != nil}, nil
}

func (s *archiveService) poll(parent context.Context) {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	n, err := s.capture.Advance(ctx, 64)
	// A newly started producer can miss the already executed, unfinalized
	// tail. Only repair gaps with a verified finalized successor. This loop
	// is the sole publisher and keeps exclusive ownership through shutdown.
	if errors.Is(err, vbkarchive.ErrCaptureGap) && s.capture.Err() == nil {
		n, err = vbkarchive.RepairTail(ctx, s.db, s.client, 8)
	}
	p := archivePoll{Time: time.Now().Unix(), Checkpoint: n, State: "ok"}
	if err == nil || errors.Is(err, vbkarchive.ErrCaptureGap) {
		tip, readErr := (archiveReads{s}).GetHeaderByNumber(ctx, rpc.FinalizedBlockNumber)
		if readErr != nil {
			err = readErr
		} else {
			p.Finalized = uint64(tip.Number)
			if p.Finalized < n {
				err = errors.New("archive finality regressed")
			} else if p.Finalized > n {
				p.State = "catching_up"
			}
		}
	}
	if errors.Is(err, vbkarchive.ErrCaptureGap) {
		p.State = "gap"
	} else if err != nil {
		p.State = "error"
	}
	s.mu.Lock()
	previous := s.last.State
	s.last = p
	s.mu.Unlock()
	if err != nil && previous != p.State && parent.Err() == nil {
		s.logger.Warn("VBK archive poll", "checkpoint", n, "err", err)
	}
}

// Stop HTTP and poll readers before the engine, but keep the writer open
// until detached execution has drained. In-process RPC cancellation alone
// does not wait for the corresponding server handlers.
func (s *archiveService) stopReaders() {
	if s.cancel == nil {
		return
	}
	s.cancel()
	s.cancel = nil
	if s.stopHTTP != nil {
		s.stopHTTP()
		s.stopHTTP = nil
	}
	s.wg.Wait()
	s.calls.Lock()
	s.closed = true
	s.calls.Unlock()
}

func (s *archiveService) stop() {
	s.stopReaders()
	if err := s.capture.Close(); err != nil {
		s.logger.Error("VBK capture stopped", "err", err)
	}
	if s.client != nil {
		s.client.Close()
	}
	s.server.Stop()
	s.db.Close()
}

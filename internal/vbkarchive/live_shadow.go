package vbkarchive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/rpc"
)

type LiveComparison struct {
	Height     uint64      `json:"height"`
	Hash       common.Hash `json:"hash"`
	Checkpoint uint64      `json:"checkpoint"`
	Finalized  uint64      `json:"finalized"`
	Values     []string    `json:"values"`
}

// LiveShadow never opens the writer's MDBX. Resolve a zero height to the
// current publication boundary. Compare the strict archive route and the
// ordinary private route with a verified native proof at the same block.
func LiveShadow(ctx context.Context, reference, private *rpc.Client, height uint64, keys []common.Hash) (LiveComparison, error) {
	var empty LiveComparison
	var status struct {
		Checkpoint   uint64
		LastPollUnix int64
		State        string
		PendingFull  *bool
		WriterFailed *bool
	}
	if err := private.CallContext(ctx, &status, "vbk_status"); err != nil {
		return empty, err
	}
	if status.PendingFull == nil || *status.PendingFull || status.WriterFailed == nil || *status.WriterFailed {
		return empty, errors.New("missing or unhealthy archive writer status")
	}
	switch status.State {
	case "ok", "gap", "catching_up":
	default:
		return empty, errors.New("archive poll unavailable")
	}
	age := time.Now().Unix() - status.LastPollUnix
	if age < 0 || age > 90 {
		return empty, errors.New("stale or future archive poll")
	}
	if height == 0 {
		height = status.Checkpoint
	}
	if err := ValidateLookup(height, len(keys)); err != nil {
		return empty, err
	}
	if height > status.Checkpoint {
		return empty, errors.New("height above archive checkpoint")
	}
	tip, err := finalizedHeader(ctx, reference)
	if err != nil {
		return empty, err
	}
	if status.Checkpoint > uint64(tip.Number) {
		return empty, errors.New("checkpoint ahead of reference finality")
	}
	h, err := getHeader(ctx, reference, height)
	if err != nil {
		return empty, err
	}
	if h.ParentHash == (common.Hash{}) || h.Number == tip.Number && h != tip {
		return empty, errors.New("inconsistent reference header")
	}
	if keys == nil {
		keys = []common.Hash{}
	}
	proof, err := sourceProof(ctx, reference, h, keys)
	if err != nil {
		return empty, fmt.Errorf("native proof: %w", err)
	}
	encoded, err := json.Marshal(proof)
	if err != nil {
		return empty, err
	}
	var expected map[string]any
	if decodeErr := json.Unmarshal(encoded, &expected); decodeErr != nil {
		return empty, decodeErr
	}
	for _, request := range []struct {
		method   string
		selector any
	}{
		{"vbk_getArchivedProof", rpc.BlockNumberOrHashWithHash(h.Hash, true)},
		{"eth_getProof", hexutil.EncodeUint64(height)},
	} {
		var got map[string]any
		if err = private.CallContext(ctx, &got, request.method, delegator, keys, request.selector); err != nil {
			return empty, fmt.Errorf("%s: %w", request.method, err)
		}
		if mismatch := compareProofFields(expected, got); mismatch != nil {
			return empty, fmt.Errorf("%s: %w", request.method, mismatch)
		}
	}
	again, err := getHeader(ctx, reference, height)
	if err != nil {
		return empty, err
	}
	if again != h {
		return empty, errors.New("reference header changed during live comparison")
	}
	values := make([]string, len(keys))
	for i, word := range proof.StorageProof {
		values[i] = word.Value.String()
	}
	return LiveComparison{height, h.Hash, status.Checkpoint, uint64(tip.Number), values}, nil
}

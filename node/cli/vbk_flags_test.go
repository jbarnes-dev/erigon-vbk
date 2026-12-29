package cli

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVBKFlags(t *testing.T) {
	cfg := buildEthCfg(t, nil)
	require.Empty(t, cfg.VBKArchive)
	require.Zero(t, cfg.VBKProofPort)
	dir := t.TempDir()
	cfg = buildEthCfg(t, []string{"--vbk.archive", dir, "--vbk.proof.port", "9545"})
	require.Equal(t, dir, cfg.VBKArchive)
	require.Equal(t, 9545, cfg.VBKProofPort)
}

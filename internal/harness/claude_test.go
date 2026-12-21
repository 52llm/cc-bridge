package harness

import (
	"reflect"
	"testing"

	"github.com/52llm/cc-bridge/internal/types"
)

func TestBuildClaudePermissionArgs(t *testing.T) {
	cases := []struct {
		name   string
		mode   types.AccessMode
		isRoot bool
		want   []string
	}{
		{
			name:   "ro non-root",
			mode:   types.ModeReadOnly,
			isRoot: false,
			want:   []string{"--permission-mode", "plan"},
		},
		{
			name:   "ws non-root",
			mode:   types.ModeWorkspace,
			isRoot: false,
			want:   []string{"--permission-mode", "acceptEdits"},
		},
		{
			name:   "full non-root",
			mode:   types.ModeFull,
			isRoot: false,
			want:   []string{"--permission-mode", "bypassPermissions"},
		},
		{
			name:   "full root falls back to acceptEdits with allowedTools",
			mode:   types.ModeFull,
			isRoot: true,
			want: []string{
				"--permission-mode", "acceptEdits",
				"--allowedTools", "Bash,Read,Edit,Write,Glob,Grep,WebFetch,WebSearch,Skill",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := buildClaudePermissionArgs(tc.mode, tc.isRoot)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("buildClaudePermissionArgs(%q, %v) = %v, want %v", tc.mode, tc.isRoot, got, tc.want)
			}
		})
	}
}

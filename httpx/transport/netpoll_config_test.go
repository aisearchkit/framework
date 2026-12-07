package transport

import "testing"

func TestConfigureNetpollBuffersRejectsInvalidSizes(t *testing.T) {
	tests := []struct {
		name          string
		initial, node int
	}{
		{name: "zero initial", initial: 0, node: 1024},
		{name: "zero node", initial: 4096, node: 0},
		{name: "negative initial", initial: -1, node: 1024},
		{name: "negative node", initial: 4096, node: -1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := ConfigureNetpollBuffers(tt.initial, tt.node); err == nil {
				t.Fatal("expected invalid buffer configuration to fail")
			}
		})
	}
}

package config

import (
	"strings"
	"testing"
	"time"
)

func TestObjectDurationValidation(t *testing.T) {
	tests := []struct {
		name    string
		modify  func(*Config)
		wantErr string
	}{
		{
			name:   "zero duration is a single pass",
			modify: func(c *Config) {},
		},
		{
			name: "duration under the phase timeout is fine",
			modify: func(c *Config) {
				c.Tools.Object.Duration = Duration(30 * time.Minute)
			},
		},
		{
			name: "negative duration is rejected",
			modify: func(c *Config) {
				c.Tools.Object.Duration = Duration(-time.Second)
			},
			wantErr: "must not be negative",
		},
		{
			// Otherwise the worker pod's deadline kills the phase
			// mid-window and the run reports an infrastructure failure
			// rather than a result.
			name: "duration at or over the phase timeout is rejected",
			modify: func(c *Config) {
				c.Tools.Object.PhaseTimeout = Duration(time.Hour)
				c.Tools.Object.Duration = Duration(time.Hour)
			},
			wantErr: "must be less than phase_timeout",
		},
		{
			name: "negative sample rate is rejected",
			modify: func(c *Config) {
				c.Tools.Object.EventSampleRate = -1
			},
			wantErr: "event_sample_rate must not be negative",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := NewDefault()
			cfg.Tools.Object.Enabled = true
			cfg.Tools.Object.Only = true
			ApplyObjectOnly(cfg)
			tt.modify(cfg)

			err := Validate(cfg)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("Validate() = %v, want an error containing %q", err, tt.wantErr)
			}
		})
	}
}

// The event stream and the sustained window are off unless asked for, so a
// run that never mentions them behaves exactly as before.
func TestObjectSustainedAndEventsDefaultOff(t *testing.T) {
	obj := NewDefault().Tools.Object
	if obj.Duration.Duration() != 0 {
		t.Errorf("default duration = %v, want 0", obj.Duration.Duration())
	}
	if obj.Events {
		t.Error("default events = true, want false")
	}
	if obj.EventSampleRate != 0 {
		t.Errorf("default event sample rate = %d, want 0", obj.EventSampleRate)
	}
}

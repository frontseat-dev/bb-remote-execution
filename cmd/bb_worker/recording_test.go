package main

import (
	"testing"

	re "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/bb_worker"
)

func TestRecordingPlatform(t *testing.T) {
	root := &bb_worker.VirtualBuildDirectoryConfiguration{InputRootAccessRecording: &bb_worker.InputRootAccessRecordingConfiguration{PlatformPropertyName: "observe"}}
	r := &bb_worker.RunnerConfiguration{Platform: &re.Platform{}}
	for _, dir := range []*bb_worker.VirtualBuildDirectoryConfiguration{nil, root} {
		got, opts, err := recordingPlatform(dir, r)
		if err != nil || got != r.Platform || len(opts) != 0 {
			t.Fatal("plain runner changed")
		}
	}
	r.RecordInputRootAccesses = true
	for _, dir := range []*bb_worker.VirtualBuildDirectoryConfiguration{nil, {}, {CaseInsensitive: true, InputRootAccessRecording: root.InputRootAccessRecording}} {
		if _, _, err := recordingPlatform(dir, r); err == nil {
			t.Fatalf("accepted unsupported directory %v", dir)
		}
	}
	got, opts, err := recordingPlatform(root, r)
	if err != nil || len(opts) != 1 || len(got.Properties) != 1 || got.Properties[0].Name != "observe" || got.Properties[0].Value != "v1" || len(r.Platform.Properties) != 0 {
		t.Fatalf("recording platform %v err %v", got, err)
	}
	r.Platform = got
	if _, _, err := recordingPlatform(root, r); err == nil {
		t.Fatal("accepted a duplicate recording property")
	}
}

func TestRecordingNamesAreReservedAcrossDirectories(t *testing.T) {
	runner := &bb_worker.RunnerConfiguration{}
	native := &bb_worker.BuildDirectoryConfiguration{Backend: &bb_worker.BuildDirectoryConfiguration_Native{Native: &bb_worker.NativeBuildDirectoryConfiguration{}}, Runners: []*bb_worker.RunnerConfiguration{runner}}
	configured := &bb_worker.VirtualBuildDirectoryConfiguration{InputRootAccessRecording: &bb_worker.InputRootAccessRecordingConfiguration{PlatformPropertyName: "custom-observe"}}
	virtual := &bb_worker.BuildDirectoryConfiguration{Backend: &bb_worker.BuildDirectoryConfiguration_Virtual{Virtual: configured}, Runners: []*bb_worker.RunnerConfiguration{{RecordInputRootAccesses: true}}}
	dirs := []*bb_worker.BuildDirectoryConfiguration{native, virtual}
	if err := validateRecordingNames(dirs); err != nil {
		t.Fatal(err)
	}
	runner.Platform = &re.Platform{Properties: []*re.Platform_Property{{Name: "custom-observe", Value: "v1"}}}
	if err := validateRecordingNames(dirs); err == nil {
		t.Fatal("native runner advertised the recording platform")
	}
}

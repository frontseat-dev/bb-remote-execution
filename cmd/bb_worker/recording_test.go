package main

import (
	"testing"

	re "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/bb_worker"
	virtualconfig "github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/filesystem/virtual"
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
	if err != nil || len(opts) != 1 || len(got.Properties) != 1 || got.Properties[0].Name != "observe" || got.Properties[0].Value != "v2" || len(r.Platform.Properties) != 0 {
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
	if err := validateRecordingConfiguration(dirs, false); err != nil {
		t.Fatal(err)
	}
	runner.Platform = &re.Platform{Properties: []*re.Platform_Property{{Name: "custom-observe", Value: "v2"}}}
	if err := validateRecordingConfiguration(dirs, false); err == nil {
		t.Fatal("native runner advertised the recording platform")
	}
}

func TestFixedDirectoryAndWritablePlatform(t *testing.T) {
	root := &bb_worker.VirtualBuildDirectoryConfiguration{
		InputRootAccessRecording: &bb_worker.InputRootAccessRecordingConfiguration{PlatformPropertyName: "observe"},
		InputRootChanges:         &bb_worker.InputRootChangesConfiguration{PlatformPropertyName: "changes"},
	}
	r := &bb_worker.RunnerConfiguration{Platform: &re.Platform{}, Concurrency: 1}
	if _, _, err := recordingPlatform(root, r); err == nil {
		t.Fatal("writable runner without observation")
	}
	r.RecordInputRootAccesses = true
	got, opts, err := recordingPlatform(root, r)
	if err != nil || len(opts) != 1 || len(got.Properties) != 2 || got.Properties[0].Name != "changes" || got.Properties[1].Name != "observe" {
		t.Fatal(got, err)
	}
	d := &bb_worker.BuildDirectoryConfiguration{FixedActionDirectory: &bb_worker.FixedActionDirectoryConfiguration{Name: "action"}, Runners: []*bb_worker.RunnerConfiguration{r}, Backend: &bb_worker.BuildDirectoryConfiguration_Virtual{Virtual: root}}
	validate := func() error { return validateRecordingConfiguration([]*bb_worker.BuildDirectoryConfiguration{d}, true) }
	if validate() == nil {
		t.Fatal("writable inputs without quota")
	}
	r.MaximumFilePoolSizeBytes = 1024
	r.MaximumFilePoolFileCount = 10
	if validateRecordingConfiguration([]*bb_worker.BuildDirectoryConfiguration{d}, false) == nil {
		t.Fatal("writable inputs without a file pool")
	}
	if err := validate(); err != nil {
		t.Fatal(err)
	}
	r.Concurrency = 2
	if validate() == nil {
		t.Fatal("shared fixed directory")
	}
	r.Concurrency = 1
	d.ForceUnstableBuildDirectoryNames = true
	if validate() == nil {
		t.Fatal("conflicting names")
	}
	d.ForceUnstableBuildDirectoryNames = false
	d.FixedActionDirectory.Name = "../bad"
	if validate() == nil {
		t.Fatal("invalid name")
	}
	d.FixedActionDirectory.Name = "action"
	r.Platform = got
	if validate() == nil {
		t.Fatal("spoofed platform")
	}
}

func TestOutputConfinementRequiresUnfilteredRecordingFUSE(t *testing.T) {
	r := &bb_worker.RunnerConfiguration{RecordInputRootAccesses: true, Platform: &re.Platform{Properties: []*re.Platform_Property{{Name: "outputConfinement", Value: "v1"}}}}
	root := &bb_worker.VirtualBuildDirectoryConfiguration{InputRootAccessRecording: &bb_worker.InputRootAccessRecordingConfiguration{PlatformPropertyName: "observe"}}
	if _, _, err := recordingPlatform(root, r); err == nil {
		t.Fatal("accepted missing FUSE mount")
	}
	root.Mount = &virtualconfig.MountConfiguration{Backend: &virtualconfig.MountConfiguration_Fuse{Fuse: &virtualconfig.FUSEMountConfiguration{}}}
	if _, opts, err := recordingPlatform(root, r); err != nil || len(opts) != 2 {
		t.Fatalf("recording FUSE: %v (%d options)", err, len(opts))
	}
	root.HiddenFilesPattern = "hidden"
	if _, _, err := recordingPlatform(root, r); err == nil {
		t.Fatal("accepted hidden files")
	}
	root.HiddenFilesPattern = ""
	r.RecordInputRootAccesses = false
	if _, _, err := recordingPlatform(root, r); err == nil {
		t.Fatal("accepted unobserved worker")
	}
}

func TestRecorderNamesCannotClaimOutputConfinement(t *testing.T) {
	for _, names := range [][2]string{{"observe", "outputConfinement"}, {"outputConfinement", "changes"}} {
		dir := &bb_worker.VirtualBuildDirectoryConfiguration{
			InputRootAccessRecording: &bb_worker.InputRootAccessRecordingConfiguration{PlatformPropertyName: names[0]},
			InputRootChanges:         &bb_worker.InputRootChangesConfiguration{PlatformPropertyName: names[1]},
		}
		if _, _, err := recordingPlatform(dir, &bb_worker.RunnerConfiguration{RecordInputRootAccesses: true, Platform: &re.Platform{}}); err == nil {
			t.Fatalf("accepted reserved recorder names %v", names)
		}
	}
}

package builder

import (
	"context"
	"os"
	"sync"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	re_cas "github.com/buildbarn/bb-remote-execution/pkg/cas"
	re_clock "github.com/buildbarn/bb-remote-execution/pkg/clock"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/access"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/inputrootaccess"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-remote-execution/pkg/runner"
	"github.com/buildbarn/bb-storage/pkg/cas/reader"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Filenames of objects to be created inside the build directory.
var (
	stdoutComponent              = path.MustNewComponent("stdout")
	stderrComponent              = path.MustNewComponent("stderr")
	deviceDirectoryComponent     = path.MustNewComponent("dev")
	inputRootDirectoryComponent  = path.MustNewComponent("root")
	serverLogsDirectoryComponent = path.MustNewComponent("server_logs")
	temporaryDirectoryComponent  = path.MustNewComponent("tmp")
	checkReadinessComponent      = path.MustNewComponent("check_readiness")
)

// capturingErrorLogger is an error logger that stores up to a single
// error. When the error is stored, a context cancelation function is
// invoked. This is used by localBuildExecutor to kill a build action in
// case an I/O error occurs on the FUSE file system.
type capturingErrorLogger struct {
	lock   sync.Mutex
	cancel context.CancelFunc
	error  error
}

func (el *capturingErrorLogger) Log(err error) {
	el.lock.Lock()
	defer el.lock.Unlock()

	if el.cancel != nil {
		el.error = err
		el.cancel()
		el.cancel = nil
	}
}

func (el *capturingErrorLogger) GetError() error {
	el.lock.Lock()
	defer el.lock.Unlock()

	return el.error
}

type localBuildExecutor struct {
	executables                    *executableMount
	commandReader                  reader.Reader[*remoteexecution.Command]
	blobUploader                   re_cas.BlobUploader
	buildDirectoryCreator          BuildDirectoryCreator
	runner                         runner_pb.RunnerClient
	clock                          clock.Clock
	maximumWritableFileUploadDelay time.Duration
	inputRootCharacterDevices      map[path.Component]filesystem.DeviceNumber
	environmentVariables           map[string]string
	forceUploadTreesAndDirectories bool
	recordInputRootAccesses        bool
	recordInputRootChanges         bool
	checkOutputConfinement         bool
}

// LocalBuildExecutorOption configures a local executor at construction.
type LocalBuildExecutorOption func(*localBuildExecutor)

// WithInputRootAccessRecording requires a virtual input root. The runner
// must stop every child of the command before returning.
func WithInputRootAccessRecording() LocalBuildExecutorOption {
	return func(be *localBuildExecutor) { be.recordInputRootAccesses = true }
}

// WithOutputConfinement checks the final changes under the private build
// directory of an unfiltered FUSE worker after the runner stops all children.
func WithOutputConfinement() LocalBuildExecutorOption {
	return func(be *localBuildExecutor) { be.checkOutputConfinement = true }
}

// WithInputRootChanges gives each action a private writable copy of its
// input files and records the resulting changes alongside its reads.
func WithInputRootChanges() LocalBuildExecutorOption {
	return func(be *localBuildExecutor) { be.recordInputRootAccesses = true; be.recordInputRootChanges = true }
}

// NewLocalBuildExecutor returns a BuildExecutor that executes build
// steps on the local system.
func NewLocalBuildExecutor(commandReader reader.Reader[*remoteexecution.Command], blobUploader re_cas.BlobUploader, buildDirectoryCreator BuildDirectoryCreator, runner runner_pb.RunnerClient, clock clock.Clock, maximumWritableFileUploadDelay time.Duration, inputRootCharacterDevices map[path.Component]filesystem.DeviceNumber, environmentVariables map[string]string, forceUploadTreesAndDirectories bool, options ...LocalBuildExecutorOption) BuildExecutor {
	be := &localBuildExecutor{
		blobUploader:                   blobUploader,
		commandReader:                  commandReader,
		buildDirectoryCreator:          buildDirectoryCreator,
		runner:                         runner,
		clock:                          clock,
		maximumWritableFileUploadDelay: maximumWritableFileUploadDelay,
		inputRootCharacterDevices:      inputRootCharacterDevices,
		environmentVariables:           environmentVariables,
		forceUploadTreesAndDirectories: forceUploadTreesAndDirectories,
	}
	for _, o := range options {
		o(be)
	}
	return be
}

func (be *localBuildExecutor) createCharacterDevices(inputRootDirectory BuildDirectory) error {
	if err := inputRootDirectory.Mkdir(deviceDirectoryComponent, 0o777); err != nil && !os.IsExist(err) {
		return util.StatusWrap(err, "Unable to create /dev directory in input root")
	}
	deviceDirectory, err := inputRootDirectory.EnterBuildDirectory(deviceDirectoryComponent)
	if err != nil {
		return util.StatusWrap(err, "Unable to enter /dev directory in input root")
	}
	defer deviceDirectory.Close()
	for name, number := range be.inputRootCharacterDevices {
		if err := deviceDirectory.Mknod(name, os.ModeDevice|os.ModeCharDevice|0o666, number); err != nil {
			return util.StatusWrapf(err, "Failed to create character device %#v", name.String())
		}
	}
	return nil
}

func (be *localBuildExecutor) CheckReadiness(ctx context.Context) error {
	buildDirectory, buildDirectoryPath, err := be.buildDirectoryCreator.GetBuildDirectory(ctx, nil)
	if err != nil {
		return util.StatusWrap(err, "Failed to get build directory")
	}
	defer buildDirectory.Close()

	// Create a useless directory inside the build directory. The
	// runner will validate that it exists.
	if err := buildDirectory.Mkdir(checkReadinessComponent, 0o777); err != nil {
		return util.StatusWrap(err, "Failed to create readiness checking directory")
	}
	_, err = be.runner.CheckReadiness(ctx, &runner_pb.CheckReadinessRequest{
		Path: buildDirectoryPath.Append(checkReadinessComponent).GetUNIXString(),
	})
	return err
}

func (be *localBuildExecutor) Execute(ctx context.Context, filePool pool.FilePool, monitor access.UnreadDirectoryMonitor, digestFunction digest.Function, request *remoteworker.DesiredState_Executing, executionStateUpdates chan<- *remoteworker.CurrentState_Executing) *remoteexecution.ExecuteResponse {
	// Timeout handling.
	response := NewDefaultExecuteResponse(request)
	action := request.Action
	if action == nil {
		attachErrorToExecuteResponse(response, status.Error(codes.InvalidArgument, "Request does not contain an action"))
		return response
	}
	if err := action.Timeout.CheckValid(); err != nil {
		attachErrorToExecuteResponse(
			response,
			util.StatusWrapWithCode(err, codes.InvalidArgument, "Invalid execution timeout"),
		)
		return response
	}
	executionTimeout := action.Timeout.AsDuration()

	// Obtain build directory.
	actionDigest, err := digestFunction.NewDigestFromProto(request.ActionDigest)
	if err != nil {
		attachErrorToExecuteResponse(response, util.StatusWrap(err, "Failed to extract digest for action"))
		return response
	}
	var actionDigestIfNotRunInParallel *digest.Digest
	if !action.DoNotCache {
		actionDigestIfNotRunInParallel = &actionDigest
	}
	buildDirectory, buildDirectoryPath, err := be.buildDirectoryCreator.GetBuildDirectory(ctx, actionDigestIfNotRunInParallel)
	if err != nil {
		attachErrorToExecuteResponse(
			response,
			util.StatusWrap(err, "Failed to acquire build environment"),
		)
		return response
	}
	defer func() {
		err := buildDirectory.Close()
		if err != nil {
			attachErrorToExecuteResponse(
				response,
				util.StatusWrap(err, "Failed to close build directory"),
			)
		}
	}()

	// Install hooks on build directory to capture file creation and
	// I/O error events.
	ctxWithIOError, cancelIOError := context.WithCancel(ctx)
	defer cancelIOError()
	ioErrorCapturer := capturingErrorLogger{cancel: cancelIOError}
	buildDirectory.InstallHooks(filePool, &ioErrorCapturer)

	executionStateUpdates <- &remoteworker.CurrentState_Executing{
		ActionDigest: request.ActionDigest,
		ExecutionState: &remoteworker.CurrentState_Executing_FetchingInputs{
			FetchingInputs: &emptypb.Empty{},
		},
	}

	// Create input root directory inside of build directory.
	if err := buildDirectory.Mkdir(inputRootDirectoryComponent, 0o777); err != nil {
		attachErrorToExecuteResponse(
			response,
			util.StatusWrap(err, "Failed to create input root directory"),
		)
		return response
	}
	inputRootDirectory, err := buildDirectory.EnterBuildDirectory(inputRootDirectoryComponent)
	if err != nil {
		attachErrorToExecuteResponse(
			response,
			util.StatusWrap(err, "Failed to enter input root directory"),
		)
		return response
	}
	defer inputRootDirectory.Close()

	inputRootDigest, err := digestFunction.NewDigestFromProto(action.InputRootDigest)
	if err != nil {
		attachErrorToExecuteResponse(
			response,
			util.StatusWrap(err, "Failed to extract digest for input root"),
		)
		return response
	}
	var writable *virtualBuildDirectory
	if be.recordInputRootChanges {
		var ok bool
		writable, ok = inputRootDirectory.(*virtualBuildDirectory)
		if !ok {
			attachErrorToExecuteResponse(response, status.Error(codes.FailedPrecondition, "Input root does not support writable files"))
			return response
		}
		if err := writable.MakeInputRootWritable(); err != nil {
			attachErrorToExecuteResponse(response, err)
			return response
		}
	}
	readCommand := sync.OnceValues(func() (*remoteexecution.Command, error) {
		commandDigest, err := digestFunction.NewDigestFromProto(action.CommandDigest)
		if err != nil {
			return nil, util.StatusWrap(err, "Failed to extract digest for command")
		}
		command, err := be.commandReader.Read(ctx, commandDigest)
		if err != nil {
			return nil, util.StatusWrap(err, "Failed to obtain command")
		}
		return command, nil
	})
	if root, ok := inputRootDirectory.(*virtualBuildDirectory); ok {
		root.recording = be.recordInputRootAccesses
	}
	if root, ok := inputRootDirectory.(*virtualBuildDirectory); ok && be.executables != nil && be.recordInputRootAccesses && !be.recordInputRootChanges {
		command, err := readCommand()
		if err != nil {
			attachErrorToExecuteResponse(response, err)
			return response
		}
		if tree := virtual.SharedExecutableTrees(command.Arguments); tree != nil {
			defer be.executables.register(&ioErrorCapturer)()
			root.tree, root.shared = tree, be.executables.files
		}
	}
	if err := inputRootDirectory.MergeDirectoryContents(ctx, &ioErrorCapturer, inputRootDigest, monitor); err != nil {
		attachErrorToExecuteResponse(response, err)
		return response
	}

	var recorder *virtual.InputRootAccessRecorder
	if be.recordInputRootAccesses {
		root, ok := inputRootDirectory.(interface {
			RecordInputRootAccesses(*virtual.InputRootAccessRecorder) error
		})
		if !ok {
			attachErrorToExecuteResponse(response, status.Error(codes.FailedPrecondition, "Input root does not support access recording"))
			return response
		}
		recorder = virtual.NewInputRootAccessRecorder()
		if err := root.RecordInputRootAccesses(recorder); err != nil {
			attachErrorToExecuteResponse(response, util.StatusWrap(err, "Failed to start input root recording"))
			return response
		}
	}
	if len(be.inputRootCharacterDevices) > 0 {
		if err := be.createCharacterDevices(inputRootDirectory); err != nil {
			attachErrorToExecuteResponse(response, err)
			return response
		}
	}

	// Create parent directories of output files and directories.
	// These are not declared in the input root explicitly.
	command, err := readCommand()
	if err != nil {
		attachErrorToExecuteResponse(response, err)
		return response
	}
	outputHierarchy, err := NewOutputHierarchy(command)
	if err != nil {
		attachErrorToExecuteResponse(response, err)
		return response
	}
	if err := outputHierarchy.CreateParentDirectories(inputRootDirectory); err != nil {
		attachErrorToExecuteResponse(response, err)
		return response
	}

	var inputRootChangesRecorder *virtual.InputRootChangesRecorder
	if be.recordInputRootChanges {
		// Start recording once everything the worker adds to
		// the input root has been added, so that only what the
		// action does is a change.
		inputRootChangesRecorder = virtual.NewInputRootChangesRecorder()
		if err := writable.RecordInputRootChanges(inputRootChangesRecorder); err != nil {
			attachErrorToExecuteResponse(response, util.StatusWrap(err, "Failed to record input root changes"))
			return response
		}
	}

	// Create a directory inside the build directory that build
	// actions may use to store temporary files. This ensures that
	// temporary files are automatically removed when the build
	// action completes. When using FUSE, it also causes quotas to
	// be applied to them.
	if err := buildDirectory.Mkdir(temporaryDirectoryComponent, 0o777); err != nil {
		attachErrorToExecuteResponse(
			response,
			util.StatusWrap(err, "Failed to create temporary directory inside build directory"),
		)
		return response
	}

	if err := buildDirectory.Mkdir(serverLogsDirectoryComponent, 0o777); err != nil {
		attachErrorToExecuteResponse(
			response,
			util.StatusWrap(err, "Failed to create server logs directory inside build directory"),
		)
		return response
	}

	executionStateUpdates <- &remoteworker.CurrentState_Executing{
		ActionDigest: request.ActionDigest,
		ExecutionState: &remoteworker.CurrentState_Executing_Running{
			Running: &emptypb.Empty{},
		},
	}

	environmentVariables := map[string]*runner_pb.StringTemplate{}
	for name, value := range be.environmentVariables {
		environmentVariables[name] = runner.NewPlainStringTemplate(value)
	}
	for _, environmentVariable := range command.EnvironmentVariables {
		environmentVariables[environmentVariable.Name] = runner.NewPlainStringTemplate(environmentVariable.Value)
	}

	// On an observing virtual worker the private build directory also
	// contains scratch space. Start after all worker setup. The writable
	// generator queue already has a different recorder on the input root.
	var effects *virtual.InputRootChangesRecorder
	if be.checkOutputConfinement && recorder != nil && inputRootChangesRecorder == nil && len(outputHierarchy.rootsToUpload) == 0 && len(command.OutputPaths) != 0 {
		if private, ok := buildDirectory.(*sharedBuildDirectory); ok {
			if directory, ok := private.BuildDirectory.(*virtualBuildDirectory); ok {
				effects = virtual.NewInputRootChangesRecorder()
				if err := directory.RecordInputRootChanges(effects); err != nil {
					effects = nil
				}
			}
		}
	}

	// Invoke the command.
	ctxWithTimeout, cancelTimeout := be.clock.NewContextWithTimeout(ctxWithIOError, executionTimeout)
	runResponse, runErr := be.runner.Run(ctxWithTimeout, &runner_pb.RunRequest{
		Arguments:            runner.NewPlainStringTemplates(command.Arguments),
		EnvironmentVariables: environmentVariables,
		WorkingDirectory:     command.WorkingDirectory,
		StdoutPath:           buildDirectoryPath.Append(stdoutComponent).GetUNIXString(),
		StderrPath:           buildDirectoryPath.Append(stderrComponent).GetUNIXString(),
		InputRootDirectory:   buildDirectoryPath.Append(inputRootDirectoryComponent).GetUNIXString(),
		TemporaryDirectory:   buildDirectoryPath.Append(temporaryDirectoryComponent).GetUNIXString(),
		ServerLogsDirectory:  buildDirectoryPath.Append(serverLogsDirectoryComponent).GetUNIXString(),
	})
	cancelTimeout()
	<-ctxWithTimeout.Done()

	// Freeze the command's observations before the worker reads outputs.
	var record *inputrootaccess.Record
	if recorder != nil {
		record = recorder.Finish()
		if effects != nil && runErr == nil && runResponse.ExitCode == 0 {
			confined, err := effects.ConfinedTo(outputHierarchy.IsBuildDirectoryOutput)
			record.BuildDirectoryOutputsConfined = err == nil && confined
		}
	}

	// If an I/O error occurred during execution, attach any errors
	// related to it to the response first. These errors should be
	// preferred over the cancelation errors that are a result of it.
	if err := ioErrorCapturer.GetError(); err != nil {
		attachErrorToExecuteResponse(response, util.StatusWrap(err, "I/O error while running command"))
	}

	// Attach the exit code or execution error.
	if runErr == nil {
		response.Result.ExitCode = int32(runResponse.ExitCode)
		response.Result.ExecutionMetadata.AuxiliaryMetadata = append(response.Result.ExecutionMetadata.AuxiliaryMetadata, runResponse.ResourceUsage...)
	} else {
		attachErrorToExecuteResponse(response, util.StatusWrap(runErr, "Failed to run command"))
	}

	// For FUSE-based workers: Attach the amount of time the action
	// ran, minus the time it was delayed reading data from storage.
	if unsuspendedDuration, ok := ctxWithTimeout.Value(re_clock.UnsuspendedDurationKey{}).(time.Duration); ok {
		response.Result.ExecutionMetadata.VirtualExecutionDuration = durationpb.New(unsuspendedDuration)
	}

	executionStateUpdates <- &remoteworker.CurrentState_Executing{
		ActionDigest: request.ActionDigest,
		ExecutionState: &remoteworker.CurrentState_Executing_UploadingOutputs{
			UploadingOutputs: &emptypb.Empty{},
		},
	}

	writableFileUploadDelayCtx, writableFileUploadDelayCancel := be.clock.NewContextWithTimeout(ctx, be.maximumWritableFileUploadDelay)
	defer writableFileUploadDelayCancel()
	writableFileUploadDelayChan := writableFileUploadDelayCtx.Done()

	// Upload command output. In the common case, the stdout and
	// stderr files are empty. If that's the case, don't bother
	// setting the digest to keep the ActionResult small.
	if stdoutDigest, err := buildDirectory.UploadFile(ctx, stdoutComponent, digestFunction, writableFileUploadDelayChan); err != nil {
		attachErrorToExecuteResponse(response, util.StatusWrap(err, "Failed to store stdout"))
	} else if stdoutDigest.GetSizeBytes() > 0 {
		response.Result.StdoutDigest = stdoutDigest.GetProto()
	}
	if stderrDigest, err := buildDirectory.UploadFile(ctx, stderrComponent, digestFunction, writableFileUploadDelayChan); err != nil {
		attachErrorToExecuteResponse(response, util.StatusWrap(err, "Failed to store stderr"))
	} else if stderrDigest.GetSizeBytes() > 0 {
		response.Result.StderrDigest = stderrDigest.GetProto()
	}
	if err := outputHierarchy.UploadOutputs(ctx, inputRootDirectory, be.blobUploader, digestFunction, writableFileUploadDelayChan, response.Result, be.forceUploadTreesAndDirectories); err != nil {
		attachErrorToExecuteResponse(response, err)
	}

	// Recursively traverse the server logs directory and attach any
	// file stored within to the ExecuteResponse.
	serverLogsDirectoryUploader := serverLogsDirectoryUploader{
		context:                 ctx,
		executeResponse:         response,
		digestFunction:          digestFunction,
		writableFileUploadDelay: writableFileUploadDelayChan,
	}
	serverLogsDirectoryUploader.uploadDirectory(buildDirectory, serverLogsDirectoryComponent, nil)

	// Compute the changes the action made to its input root, now
	// that the runner has reported that the command has finished.
	// As with recording accesses, the runner is responsible for
	// ensuring that nothing the command started is still running.
	if inputRootChangesRecorder != nil && executeResponseIsSuccessful(response) {
		for _, entry := range response.Result.ExecutionMetadata.AuxiliaryMetadata {
			if entry.MessageIs(&inputrootaccess.ChangesReference{}) {
				attachErrorToExecuteResponse(response, status.Error(codes.InvalidArgument, "Input root changes reference already present"))
				return response
			}
		}
		if changes, err := inputRootChangesRecorder.Finish(ctx, be.blobUploader, digestFunction, writableFileUploadDelayChan); err != nil {
			attachErrorToExecuteResponse(response, util.StatusWrap(err, "Failed to compute input root changes"))
		} else if changesDigest, err := uploadMessage(ctx, be.blobUploader, digestFunction, changes); err != nil {
			attachErrorToExecuteResponse(response, util.StatusWrap(err, "Failed to store input root changes"))
		} else if changesReference, err := anypb.New(&inputrootaccess.ChangesReference{
			ChangesDigest: changesDigest.GetProto(),
		}); err != nil {
			attachErrorToExecuteResponse(response, util.StatusWrap(err, "Failed to create input root changes reference"))
		} else {
			response.Result.ExecutionMetadata.AuxiliaryMetadata = append(response.Result.ExecutionMetadata.AuxiliaryMetadata, changesReference)
		}
	}

	if record != nil {
		publishInputRootRecord(ctx, be.blobUploader, digestFunction, action, record, response)
	}
	return response
}

type serverLogsDirectoryUploader struct {
	context                 context.Context
	executeResponse         *remoteexecution.ExecuteResponse
	digestFunction          digest.Function
	writableFileUploadDelay <-chan struct{}
}

func (u *serverLogsDirectoryUploader) uploadDirectory(parentDirectory UploadableDirectory, dName path.Component, dPath *path.Trace) {
	d, err := parentDirectory.EnterUploadableDirectory(dName)
	if err != nil {
		attachErrorToExecuteResponse(u.executeResponse, util.StatusWrapf(err, "Failed to enter server logs directory %#v", dPath.GetUNIXString()))
		return
	}
	defer d.Close()

	files, err := d.ReadDir()
	if err != nil {
		attachErrorToExecuteResponse(u.executeResponse, util.StatusWrapf(err, "Failed to read server logs directory %#v", dPath.GetUNIXString()))
		return
	}

	for _, file := range files {
		childName := file.Name()
		childPath := dPath.Append(childName)
		switch fileType := file.Type(); fileType {
		case filesystem.FileTypeRegularFile:
			if childDigest, err := d.UploadFile(u.context, childName, u.digestFunction, u.writableFileUploadDelay); err == nil {
				u.executeResponse.ServerLogs[childPath.GetUNIXString()] = &remoteexecution.LogFile{
					Digest: childDigest.GetProto(),
				}
			} else {
				attachErrorToExecuteResponse(u.executeResponse, util.StatusWrapf(err, "Failed to store server log %#v", childPath.GetUNIXString()))
			}
		case filesystem.FileTypeDirectory:
			u.uploadDirectory(d, childName, childPath)
		}
	}
}

func publishInputRootRecord(ctx context.Context, uploader re_cas.BlobUploader, f digest.Function, action *remoteexecution.Action, record *inputrootaccess.Record, response *remoteexecution.ExecuteResponse) {
	if !executeResponseIsSuccessful(response) {
		return
	}
	meta := response.Result.ExecutionMetadata
	// A directory move can put an entire unread subtree into the
	// changes. Only the exact input root proves those bytes unchanged.
	reusable := !record.ExactOnly && eligibleForObservedReuse(action)
	for _, entry := range meta.AuxiliaryMetadata {
		if entry.MessageIs(&inputrootaccess.ChangesReference{}) {
			reusable = false
		}
		if entry.MessageIs(&inputrootaccess.RecordReference{}) {
			attachErrorToExecuteResponse(response, status.Error(codes.InvalidArgument, "Input root record reference already present"))
			return
		}
	}
	reference := &inputrootaccess.RecordReference{}
	if reusable {
		weak, err := GetInputRootAccessWeakKey(f, action, virtual.InputRootAccessRecorderVersion)
		if err != nil {
			attachErrorToExecuteResponse(response, util.StatusWrap(err, "Failed to compute input root access weak key"))
			return
		}
		reference.WeakKeyDigest = weak.GetProto()
	}
	recorded, err := uploadMessage(ctx, uploader, f, record)
	if err != nil {
		attachErrorToExecuteResponse(response, util.StatusWrap(err, "Failed to upload input root record"))
		return
	}
	reference.RecordDigest = recorded.GetProto()
	ref, err := anypb.New(reference)
	if err != nil {
		attachErrorToExecuteResponse(response, util.StatusWrap(err, "Failed to encode input root record reference"))
		return
	}
	meta.AuxiliaryMetadata = append(meta.AuxiliaryMetadata, ref)
}

func uploadMessage(ctx context.Context, uploader re_cas.BlobUploader, f digest.Function, message proto.Message) (digest.Digest, error) {
	data, err := proto.Marshal(message)
	if err != nil {
		return digest.Digest{}, err
	}
	return uploader.UploadBlob(ctx, f, re_cas.ByteSliceFileReader(data))
}

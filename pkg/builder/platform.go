package builder

import (
	"slices"
	"strings"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// AddPlatformProperty returns a copy of a platform to which a property
// is added. As REv2 requires, the properties of the resulting platform
// are sorted by name and value. The platform may not already contain a
// property of the same name, as a worker would then advertise a
// different value than configured.
//
// This function can be used by bb_worker to advertise properties of
// its runners that are derived from its configuration, such as the
// version of the input root access recorder.
func AddPlatformProperty(platform *remoteexecution.Platform, name, value string) (*remoteexecution.Platform, error) {
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "Platform property name is empty")
	}
	newPlatform := &remoteexecution.Platform{}
	if platform != nil {
		newPlatform = proto.Clone(platform).(*remoteexecution.Platform)
	}
	for _, property := range newPlatform.Properties {
		if property.Name == name {
			return nil, status.Errorf(codes.InvalidArgument, "Platform already contains a property named %#v", name)
		}
	}
	newPlatform.Properties = append(newPlatform.Properties, &remoteexecution.Platform_Property{
		Name:  name,
		Value: value,
	})
	slices.SortFunc(newPlatform.Properties, func(a, b *remoteexecution.Platform_Property) int {
		if c := strings.Compare(a.Name, b.Name); c != 0 {
			return c
		}
		return strings.Compare(a.Value, b.Value)
	})
	return newPlatform, nil
}

//go:build wireinject
// +build wireinject

// The build tag makes sure the stub is not built in the final build.

package main

import (
	"log/slog"

	"review-job/internal/conf"
	"review-job/internal/job"

	"github.com/go-kratos/kratos/v3"
	"github.com/google/wire"
)

// wireApp init kratos application.
func wireApp(*slog.Logger, *conf.Kafka, *conf.Elasticsearch) (*kratos.App, func(), error) {
	panic(wire.Build(job.ProviderSet, newApp))
}

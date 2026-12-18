package observability

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// TracingConfig настраивает опциональный экспорт трейсов по OTLP/HTTP.
type TracingConfig struct {
	ServiceName string
	Endpoint    string
	SampleRatio float64
}

// SetupTracing включает OTLP/HTTP экспорт трейсов, если задан Endpoint.
// При пустом Endpoint возвращает no-op shutdown и nil, не меняя глобальные
// настройки OpenTelemetry. Возвращённую функцию shutdown нужно вызвать
// при остановке сервиса, чтобы дослать буферизованные спаны.
func SetupTracing(ctx context.Context, cfg TracingConfig) (func(context.Context) error, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return func(context.Context) error { return nil }, nil
	}

	endpoint, err := normalizeTracesEndpoint(cfg.Endpoint)
	if err != nil {
		return nil, err
	}

	exporter, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint))
	if err != nil {
		return nil, fmt.Errorf("создание OTLP экспортера: %w", err)
	}

	res := resource.NewSchemaless(attribute.String("service.name", cfg.ServiceName))
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))),
	)

	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	return tp.Shutdown, nil
}

// normalizeTracesEndpoint приводит базовый OTLP endpoint к URL конкретного сигнала.
// По стандарту OTEL_EXPORTER_OTLP_ENDPOINT — базовый адрес коллектора, поэтому
// пустой путь или "/" дополняется до "/v1/traces". Явно заданный путь сохраняется.
func normalizeTracesEndpoint(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("некорректный OTLP endpoint %q: %w", raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("OTLP endpoint должен использовать http или https, получено %q", raw)
	}
	if u.Host == "" {
		return "", fmt.Errorf("OTLP endpoint должен содержать хост, получено %q", raw)
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = "/v1/traces"
	}
	return u.String(), nil
}

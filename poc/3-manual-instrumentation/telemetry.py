from opentelemetry import metrics, trace


def get_tracer(name: str = "control-tower") -> trace.Tracer:
    return trace.get_tracer(name)


def get_meter(name: str = "control-tower") -> metrics.Meter:
    return metrics.get_meter(name)

import json
import math
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.options.pipeline_options import SetupOptions

project_id = "cloud-comp-m1"
raw_topic_id = "smartmeter_raw"
clean_topic_id = "smartmeter_clean"

def parse_json(b: bytes) -> dict:
    return json.loads(b.decode("utf-8"))

def has_missing(d: dict) -> bool:
    for k in ("temperature", "humidity", "pressure"):
        v = d.get(k, None)
        if v is None:
            return True
        if isinstance(v, float) and math.isnan(v):
            return True
    return False

def convert_units(d: dict) -> dict:
    p_kpa = float(d["pressure"])
    t_c = float(d["temperature"])

    out = dict(d)
    out["pressure_psi"] = p_kpa / 6.895
    out["temperature_F"] = t_c * 1.8 + 32
    return out

def to_bytes(d: dict) -> bytes:
    return json.dumps(d).encode("utf-8")

def run():
    input_topic = f"projects/{project_id}/topics/{raw_topic_id}"
    output_topic = f"projects/{project_id}/topics/{clean_topic_id}"

    pipeline_options = PipelineOptions()

    with beam.Pipeline(options=pipeline_options) as p:
        (
            p
            | "ReadFromPubSub" >> beam.io.ReadFromPubSub(topic=input_topic)
            | "ToDict" >> beam.Map(parse_json)
            | "FilterMissing" >> beam.Filter(lambda d: not has_missing(d))
            | "ConvertUnits" >> beam.Map(convert_units)
            | "ToBytes" >> beam.Map(to_bytes)
            | "WriteToPubSub" >> beam.io.WriteToPubSub(output_topic)
        )

if __name__ == "__main__":
    run()

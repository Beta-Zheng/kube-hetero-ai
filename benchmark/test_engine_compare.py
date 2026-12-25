"""CPU-only unit tests for the vLLM vs SGLang comparison suite."""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "runners" / "engine_compare"))
import compare_vllm_sglang as cmp


def test_tuned_command_builders():
    v_cmd = cmp.build_vllm_cmd("/models/Qwen3-8B", "Qwen3-8B", port=8102, enable_sleep=True)
    assert "--enable-prefix-caching" in v_cmd
    assert "--enable-chunked-prefill" in v_cmd
    assert "--enable-sleep-mode" in v_cmd
    assert "--gpu-memory-utilization" in v_cmd

    s_cmd = cmp.build_sglang_cmd("/models/Qwen3-8B", "Qwen3-8B", port=8102, enable_memory_saver=True)
    assert "--schedule-policy" in s_cmd and "lpm" in s_cmd
    assert "--chunked-prefill-size" in s_cmd
    assert "--enable-memory-saver" in s_cmd
    assert "--attention-backend" in s_cmd


def test_mock_end_to_end_comparison(tmp_path):
    v_srv, v_url = cmp._start_mock_server("vllm", "Qwen3-8B")
    s_srv, s_url = cmp._start_mock_server("sglang", "Qwen3-8B")
    try:
        v_res = asyncio.run(cmp.execute_run(
            "vllm", v_url, "Qwen3-8B", tmp_path / "vllm",
            concurrencies=[1, 4], requests_per_level=4, max_tokens=6,
            prefix_tokens=128, prefix_requests=4, batch_requests=6, batch_concurrency=3,
            run_lifecycle=True, cold_start_s=12.5, mock=True,
        ))
        s_res = asyncio.run(cmp.execute_run(
            "sglang", s_url, "Qwen3-8B", tmp_path / "sglang",
            concurrencies=[1, 4], requests_per_level=4, max_tokens=6,
            prefix_tokens=128, prefix_requests=4, batch_requests=6, batch_concurrency=3,
            run_lifecycle=True, cold_start_s=10.2, mock=True,
        ))
        for res in (v_res, s_res):
            assert len(res["concurrency"]) == 2
            assert all(row["success_rate"] == 1.0 for row in res["concurrency"])
            assert res["prefix"]["warm"]["success_rate"] == 1.0
            assert res["prefix"]["ttft_speedup_p50"] is not None
            assert res["batch"]["completed"] == 6
            assert res["lifecycle"]["sleep_confirmed"] is True
            assert res["lifecycle"]["post_wake_ok"] is True

        report = cmp.render_markdown_report(v_res, s_res)
        assert "# vLLM vs SGLang Performance Comparison" in report
        assert "## 3. Time-Sharing Lifecycle (Sleep Mode vs Memory Saver)" in report
        assert "12.5" in report and "10.2" in report
    finally:
        v_srv.shutdown()
        v_srv.server_close()
        s_srv.shutdown()
        s_srv.server_close()

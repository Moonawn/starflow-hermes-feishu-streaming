"""Native starflow view and synthetic timing boundaries."""
import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from moonawn_feishu.engine import Engine
from moonawn_feishu.fake_lark import FakeLark
from moonawn_feishu.model import Event, Identity, Phase, Route, digest
from moonawn_feishu.render import CARD_BYTES, render, body_text
from moonawn_feishu.store import Store
from moonawn_feishu.telemetry import TurnTelemetry, metric_lines, starflow_line


class StarflowTests(unittest.TestCase):
    def river(self, **kwargs):
        phase = self.phase(**kwargs)
        phase.header.update(edition="river", tool="wake", write="sail", pause="pause", error="sunset")
        return phase

    def test_river_identity_and_stage_changes_follow_native_events(self):
        phase = self.river(metrics={"progress": "核对今天的发货量", "session_tag": "ABC123"})
        def check(expected):
            card = render(phase)
            head, *body, panel = card["body"]["elements"]
            self.assertEqual(head["columns"][1]["elements"][0]["img_key"], expected)
            self.assertIn("星流", head["columns"][0]["elements"][0]["content"])
            self.assertNotIn("ABC123", str(head))
            self.assertIn("#ABC123", str(panel))
            self.assertEqual(panel["element_id"], "metrics")
            return body, panel["header"]["title"]["content"]
        body, title = check("live")
        self.assertEqual(body[0]["element_id"], "live_note")
        self.assertIn("等待首段", title)
        self.assertFalse(body_text(render(phase)))
        phase.tools["x"] = dict(label="terminal", state="running", iteration=1, preview="private command")
        self.assertIn("执行命令", check("wake")[1])
        self.assertNotIn("private command", check("wake")[1])
        phase.metrics.pop("progress")
        phase.tools["x"]["state"] = "done"
        phase.body = "正文"
        self.assertEqual(check("sail")[0][0]["content"], "正文")
        phase.clarify_prompt = "请选择"
        self.assertIn("待选择", check("pause")[1])
        phase.clarify_prompt = ""
        phase.activity_motion = False
        check("still")
        phase.activity_motion = True
        phase.terminal = "error"
        self.assertIn("未完成", check("sunset")[1])
        phase.terminal = "final"
        self.assertNotIn("已完成", check("still")[1])
        phase.header_layout = 5
        self.assertNotIn("background_style", render(Phase.decode(phase.encode()))["body"]["elements"][0])

    def test_river_summary_limits_and_detail_preserve_reported_values(self):
        p = self.river(body="原文", terminal="final", metrics={
            "iteration": 120, "elapsed_s": 13.5, "model": "demo-flash", "session_tag": "unsafe-tag",
            "usage": {"input": 1000, "output": 102, "cache_read": 0, "cache_write": 30},
            "output_rate": 7.6, "rate_basis": "turn_elapsed", "first_body_s": 2, "output_span_s": 11.5,
            "timeline": [{"iteration": i, "model_elapsed": .1, "ended": True} for i in range(1, 121)]})
        p.header["title"] = "有几个字符的长标题"
        head, answer, panel = render(p)["body"]["elements"]
        self.assertNotIn(p.header["title"], str(head))
        self.assertEqual(answer["content"], "原文")
        title = panel["header"]["title"]["content"].replace("\u00a0", " ").replace("\u2060", "")
        self.assertNotIn("\n", title)
        for value in ("Agentloop 120", "13.5s", "1,102 Token", "命中 0%", "7.6 tok/s"):
            self.assertIn(value, title)
        self.assertNotIn("demo-flash", title)
        details = json.dumps(panel["elements"], ensure_ascii=False).replace("\u00a0", " ")
        for value in ("demo-flash", "创建 30", "等首段 2.0s", "产出 11.5s", p.header["title"]):
            self.assertIn(value, details)
        self.assertNotIn("unsafe-tag", details)
        self.assertEqual(details.count("Think"), 5)
        p.header["footer"] = "compact"
        slim = render(p)["body"]["elements"][-1]
        self.assertNotIn("命中", slim["header"]["title"]["content"].replace("\u2060", ""))
        self.assertIn("命中", str(slim["elements"]))

    def phase(self, **kwargs):
        return Phase(Identity(Route('demo', 'bot', 'demo', 'private', 'topic'), 'turn'),
                     header={'style': 'starflow', 'png': 'still', 'gif': 'live', 'title': '青杉'}, **kwargs)

    def test_wait_output_span_and_no_session_id_in_card(self):
        now = [10.0]
        meter = TurnTelemetry(clock=lambda: now[0])
        agent = SimpleNamespace(session_id='private-session-for-test', model='demo')
        meter.attach(agent)
        now[0] = 13.2
        meter.note_content()
        now[0] = 16
        meter.note_content()
        now[0] = 18
        data = meter.finish(success=True)
        now[0] = 19
        self.assertEqual(meter.snapshot(), data)
        self.assertEqual((data['first_body_s'], data['output_span_s']), (3.2, 4.8))
        card = render(self.phase(metrics=data, body='原始答案', terminal='final'))
        text = json.dumps(card, ensure_ascii=False).replace('\u00a0', ' ').replace('\u2060', '')
        self.assertIn('#'+digest(agent.session_id)[:6].upper(), text)
        self.assertNotIn(agent.session_id, text)
        self.assertIn('等首段 3.2s', text)
        self.assertIn('产出 4.8s', text)
        self.assertEqual(body_text(card), '原始答案')
        self.assertEqual(card['body']['elements'][0]['columns'][1]['elements'][0]['img_key'], 'still')

    def test_unreported_wait_and_cache_are_not_fabricated(self):
        data = TurnTelemetry().finish()
        self.assertNotIn('first_body_s', data)
        self.assertIn('命中 —', metric_lines(data, starflow=True)[0])
        data['usage'] = {'input': 4, 'output': 1, 'cache_read': 0}
        self.assertIn('命中 0%', metric_lines(data, starflow=True)[0])
        self.assertNotIn('等首段', json.dumps(render(self.phase(metrics=data)), ensure_ascii=False))

    def test_suppress_duplicate_progress_keep_failure_and_hide_success(self):
        phase = self.phase(body='已输出', tools={'a': dict(label='read_file', state='done',
                           preview='record', iteration=1, elapsed=.2)})
        card = render(phase, ripple_key='unused')
        elements = card['body']['elements']
        self.assertNotIn('background_style', elements[0])
        self.assertNotIn('stream_state', [e.get('element_id') for e in elements])
        self.assertNotIn('usage_summary', json.dumps(elements))
        def expanded():
            rows = render(phase)['body']['elements'][-1]['elements']
            return next(r['expanded'] for r in rows if r.get('element_id') == 'loop_1')
        self.assertFalse(expanded())
        phase.tools['a']['state'] = 'failed'
        self.assertTrue(expanded())

    def test_no_untrusted_identifier_rendered(self):
        card = render(self.phase(metrics={'session_tag': 'raw-private-value'}))
        self.assertNotIn('raw-private-value', json.dumps(card))

    def test_motion_transition_priority_and_static_preference(self):
        p = self.phase()
        p.header.update(tool='running', write='writing', pause='amber', error='coral')
        def image():
            return render(p)['body']['elements'][0]['columns'][1]['elements'][0]['img_key']
        self.assertEqual(image(), 'live')
        p.body = '已输出'
        self.assertEqual(image(), 'writing')
        p.tools['call'] = dict(label='terminal', state='running', iteration=1)
        self.assertEqual(image(), 'running')
        p.clarify_prompt = '请选择'
        self.assertEqual(image(), 'amber')
        p.clarify_prompt = ''
        p.activity_motion = False
        self.assertEqual(image(), 'still')
        p.activity_motion = True
        p.metrics['waiting'] = True
        self.assertEqual(image(), 'amber')
        p.terminal = 'error'
        self.assertEqual(image(), 'coral')
        p.terminal = 'final'
        self.assertEqual(image(), 'still')
        p.terminal = 'cancel'
        self.assertEqual(image(), 'still')

    def test_footer_one_line_equal_clock_precision_and_exact_breakdown(self):
        p = self.phase(body='正文', terminal='final', metrics=dict(
            elapsed=12, elapsed_s=12.29, iteration=2, first_body_s=12.11, output_span_s=.18,
            usage=dict(input=34569, output=591, reasoning=348, cache_read=34176, cache_write=0),
            model='deepseek-flash', output_rate=48.1, rate_basis='turn_elapsed',
            api_calls=2, tools_started=1, tools_done=1, timeline=[
                dict(iteration=1, model_elapsed=2.8, tools_started=1, tools_done=1),
                dict(iteration=2, model_elapsed=1.1)]))
        panel = render(p)['body']['elements'][-1]
        title = panel['header']['title']['content'].replace('\u00a0', ' ')
        self.assertNotIn('\n', title)
        self.assertIn('12.3s · deepseek-flash · 35.2K Token · 命中 98.86% · 均速 48.1 tok/s', title)
        self.assertIn('Answer', panel['elements'][1]['content'])
        time = panel['elements'][-2]['content']
        usage = panel['elements'][-1]
        self.assertEqual(usage['element_id'], 'loop_usage')
        self.assertFalse(usage['expanded'])
        totals = usage['header']['title']['content'].replace('\u00a0', ' ')
        for field in ['35,160 Token', '输入 34,569', '输出 591']:
            self.assertIn(field, totals)
        raw = usage['elements'][0]['content']
        self.assertIn('含\u2060推\u2060理\u00a0348', raw)
        self.assertIn('工\u2060具\u00a01/1', raw)
        facts = (raw + time).replace('\u00a0', ' ').replace('\u2060', '')
        self.assertNotIn('98.86%', facts)
        for field in ['等首段 12.1s', '产出 180ms', '创建 0', '含推理 348', '非缓存输入 393']:
            self.assertIn(field, facts)
        p.header['footer'] = 'compact'
        slim = render(p)['body']['elements'][-1]
        self.assertNotIn('deepseek-flash', slim['header']['title']['content'])
        detail = slim['elements'][-1]['elements'][0]['content']
        self.assertIn('命中\u00a098.86%', detail.replace('\u2060', ''))
        self.assertIn('deepseek-flash', detail)

    def test_native_flow_has_one_status_no_placeholders_and_no_premature_speed(self):
        p = self.phase(metrics={'elapsed_s': 2.1, 'iteration': 1},
                       tools={'x': dict(label='terminal', state='running', iteration=1)})
        head, rule, panel = render(p)['body']['elements']
        self.assertIn('terminal 运行中', json.dumps(head, ensure_ascii=False))
        self.assertEqual(rule['tag'], 'hr')
        self.assertNotIn('—', panel['header']['title']['content'])
        p.metrics.update(usage=dict(input=100, output=25, cache_read=0),
                         output_rate=50, rate_basis='turn_elapsed')
        title = render(p)['body']['elements'][-1]['header']['title']['content']
        self.assertIn('命中\u00a00%', title)
        self.assertNotIn('tok/s', title)
        p.header_layout = 4
        old = render(Phase.decode(p.encode()))
        self.assertIn('stream_state', json.dumps(old))
        self.assertIn('tok/s', old['body']['elements'][-1]['header']['title']['content'])

    def test_unavailable_counters_and_long_model(self):
        model = 'provider/long-public-example-model-name-v7'
        p = self.phase(metrics={'model': model, 'elapsed_s': 59.98})
        title = starflow_line(p.metrics).replace('\u00a0', ' ')
        self.assertIn('1m00.0s', title)
        self.assertIn('命中 —', title)
        self.assertNotIn(model, title)
        self.assertIn(model, render(p)['body']['elements'][-1]['elements'][-1]['content'])
        self.assertNotIn('100%', starflow_line({'usage': {'input': 0, 'output': 1, 'cache_read': 0}}))

    def test_legacy_starflow_receipt_retains_its_presentation(self):
        p = self.phase(header_layout=3, body='已输出', metrics={'iteration': 1, 'elapsed': 12})
        old = render(Phase.decode(p.encode()))
        self.assertEqual(old['config']['streaming_config']['print_strategy'], 'fast')
        panel = old['body']['elements'][-1]
        self.assertIn('\n', panel['header']['title']['content'])
        self.assertEqual(panel['elements'][0]['element_id'], 'usage_summary')

    def test_hundred_round_budget_preserves_failure_and_answer(self):
        p = self.phase()
        for i in range(1, 121):
            p.apply(Event(p.identity, str(i), i, 'tool', 'read_file', tool_id=str(i),
                          tool_state='failed' if i == 2 else 'done',
                          data={'iteration': i, 'elapsed': 1.5, 'preview': 'sample ' + str(i)}))
        p.metrics = {'iteration': 120, 'tools_started': 120, 'tools_done': 120}
        p.apply(Event(p.identity, 'final', 121, 'final', '完整内容。' * 650 + ' END'))
        card = render(p)
        self.assertEqual(body_text(card), p.body)
        self.assertLessEqual(len(json.dumps(card, ensure_ascii=False).encode()), CARD_BYTES)
        rows = card['body']['elements'][-1]['elements']
        self.assertLessEqual(len(rows), 10)
        self.assertIn('sample 2', json.dumps(rows, ensure_ascii=False))
        self.assertIn('显示最近 5 轮', json.dumps(rows, ensure_ascii=False))


class StarflowDeliveryTests(unittest.IsolatedAsyncioTestCase):
    def live_session(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        store = Store(Path(directory.name) / 'live.db')
        self.addCleanup(store.close)
        fake = FakeLark()
        engine = Engine(store, fake)
        identity = Identity(Route('app', 'bot', 'profile', 'chat', 'B'), 'turn')
        p = engine.accept(Event(identity, 'begin', 0, 'begin', data={'header': dict(
            style='starflow', png='still', gif='wait', write='writing')}))
        return engine, fake, p

    async def test_native_timer_and_bursty_text_do_not_remount_the_card(self):
        engine, fake, p = self.live_session()
        await engine.sync(p.identity.key)
        p.metrics.update(elapsed_s=4)
        await engine.sync(p.identity.key)
        self.assertEqual(fake.counts['update_metrics'], 1)
        text = '雾港书店。' + '库存核对，' * 24
        engine.accept(Event(p.identity, 'one', 1, 'snapshot', text))
        await engine.sync(p.identity.key)
        self.assertEqual([h[2] for h in fake.history[-2:]], ['雾港书店。', text])
        p.metrics.update(elapsed_s=5)
        engine.accept(Event(p.identity, 'two', 2, 'snapshot', text+'完成'))
        await engine.sync(p.identity.key)
        self.assertEqual(fake.counts['update_body'], 2)
        self.assertEqual(fake.counts['update'], 1)
        engine.accept(Event(p.identity, 'fix', 3, 'snapshot', '更正库存'))
        await engine.sync(p.identity.key)
        self.assertEqual(fake.history[-1][0], 'update')
        self.assertEqual(body_text(fake.cards[p.card_id]['card']), '更正库存')

    async def test_final_racing_first_phrase_still_needs_a_separate_verified_final(self):
        for final in ('更短的修订', '雾港书店。修订了未展示的部分', '雾港书店。' + '核对' * 50 + '结束'):
            engine, fake, p = self.live_session()
            await engine.sync(p.identity.key)
            entered, release = asyncio.Event(), asyncio.Event()
            fake.update_barrier = entered, release
            text = '雾港书店。' + '核对' * 50
            engine.accept(Event(p.identity, 'one', 1, 'snapshot', text))
            writer = asyncio.create_task(engine.sync(p.identity.key))
            await asyncio.wait_for(entered.wait(), 2)
            engine.accept(Event(p.identity, 'end', 2, 'final', final))
            release.set()
            await writer
            self.assertEqual(fake.counts['update_body'], int(final.startswith('雾港书店。')))
            self.assertFalse(engine.confirmed(p.identity, final))
            await engine.sync(p.identity.key)
            self.assertTrue(engine.confirmed(p.identity, final))
            self.assertEqual(body_text(fake.cards[p.card_id]['card']), final)
            self.assertEqual(p.seal, 'closed')
            self.assertFalse(engine._flow_frames)

    async def test_river_sends_complete_lead_while_switching_to_writing(self):
        for intro, expected in (("**下午场到场率为 94%。**", "**下午场到场率为 94%。**"),
                                ("## 本周安排", "## 本周安排"), ("**未完成的段落", ""),
                                ("**[链接](https://example.com)**", ""), ("## 标题 \x60代码\x60", "")):
            engine, fake, p = self.live_session()
            p.header["edition"] = "river"
            await engine.sync(p.identity.key)
            text = intro + "\n\n" + "核对数字。" * 20
            engine.accept(Event(p.identity, 'one', 1, 'snapshot', text))
            await engine.sync(p.identity.key)
            self.assertEqual([v[2] for v in fake.history[-2:]], [expected, text])
            self.assertEqual(fake.counts["update_body"], 1)

    async def test_markdown_anchor_and_long_output_keep_clock_and_body_independent(self):
        engine, fake, p = self.live_session()
        now = [100]
        engine.clock = lambda: now[0]
        await engine.sync(p.identity.key)
        text = '**库存核对**\n\n' + '核对数字。' * 100
        engine.accept(Event(p.identity, 'one', 1, 'snapshot', text))
        await engine.sync(p.identity.key)
        self.assertEqual([v[2] for v in fake.history[-2:]], ['', text])
        now[0] += 6
        p.metrics.update(elapsed_s=6)
        engine.accept(Event(p.identity, 'two', 2, 'snapshot', text+'结束'))
        await engine.sync(p.identity.key)
        self.assertEqual([v[0] for v in fake.history[-2:]], ['update_body', 'update_metrics'])
        self.assertEqual(body_text(fake.cards[p.card_id]['card']), text+'结束')

    async def test_rejected_timer_falls_back_but_uncertain_timer_does_not(self):
        for fault in ('reject', 'lost_ack', 'rate_limit'):
            engine, fake, p = self.live_session()
            await engine.sync(p.identity.key)
            fake.fail_next('update_metrics', fault)
            p.metrics.update(elapsed_s=3)
            await engine.sync(p.identity.key)
            self.assertEqual(fake.counts['update'], int(fault == 'reject'))
            self.assertEqual(fake.counts['create'], 1)
            self.assertEqual(p.delivery, 'unknown' if fault == 'lost_ack' else 'pending')
            if fault == 'reject':
                p.metrics.update(elapsed_s=5)
                await engine.sync(p.identity.key)
                self.assertEqual(fake.counts['update_metrics'], 1)
                self.assertEqual(fake.counts['update'], 2)

    async def test_two_threads_keep_their_own_long_and_short_finals(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / 'offline.db')
            try:
                fake = FakeLark()
                engine = Engine(store, fake)
                async def run(thread, text):
                    identity = Identity(Route('app', 'bot', 'profile', 'chat', thread), 'same-turn')
                    header = dict(style='starflow', title=thread, gif='wait', png='done', write='write')
                    phase = engine.accept(Event(identity, 'begin', 0, 'begin', data={'header': header}))
                    engine.accept(Event(identity, 'body', 1, 'snapshot', text[:30]))
                    await engine.sync(identity.key)
                    await asyncio.sleep(0)
                    engine.accept(Event(identity, 'answer', 2, 'final', text))
                    await engine.sync(identity.key)
                    self.assertTrue(engine.confirmed(identity, text))
                    return phase
                long = ('长段落\n' * 9000) + '末尾校验'
                a, b = await asyncio.gather(run('A', long), run('B', '短答复'))
                self.assertNotEqual(a.card_id, b.card_id)
                self.assertEqual(a.mode, 'text')
                self.assertTrue(all(msg['route'].thread == 'A' for msg in fake.messages.values()))
                self.assertEqual(''.join(msg['text'] for msg in fake.messages.values()), long)
                self.assertEqual(body_text(fake.cards[b.card_id]['card']), '短答复')
                self.assertEqual(b.seal, 'closed')
            finally:
                store.close()

    async def test_incremental_delivery_and_final_override_on_original_card(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / 'offline.db')
            try:
                fake = FakeLark()
                engine = Engine(store, fake)
                identity = Identity(Route('app', 'bot', 'profile', 'chat', 'topic'), 'turn')
                p = engine.accept(Event(identity, 'begin', 0, 'begin',
                                        data={'header': dict(style='starflow', png='still', gif='flow')}))
                for seq, body in enumerate(('一', '一段', '一段完整预览'), 1):
                    engine.accept(Event(identity, str(seq), seq, 'snapshot', body))
                    await engine.sync(identity.key)
                self.assertEqual(fake.counts['update_body'], 2)
                config = fake.cards[p.card_id]['card']['config']
                self.assertEqual(config['streaming_config']['print_strategy'], 'fast')
                engine.accept(Event(identity, 'final', 4, 'final', '短终稿'))
                await engine.sync(identity.key)
                self.assertTrue(engine.confirmed(identity, '短终稿'))
                self.assertEqual(p.seal, 'closed')
                self.assertEqual(fake.counts['create'], 1)
                self.assertEqual(body_text(fake.cards[p.card_id]['card']), '短终稿')
            finally:
                store.close()

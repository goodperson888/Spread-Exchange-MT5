import copy
import json
import threading
import unittest
from types import SimpleNamespace as NS
from unittest.mock import Mock, patch

import _test_runtime
import server
import test_connection


class PairProfilesHttpTests(unittest.TestCase):
    request=test_connection.HttpTests.request

    def setUp(self):
        test_connection.HttpTests.setUp(self)
        self.runtime=NS(lock=threading.RLock(),engine=NS(state={'enabled':False,'recovery':False},active=Mock(return_value=[])),
                        _disconnect_pair_resources=Mock(),_native_connection_pending=Mock(return_value=False),
                        config=None,plan=None,quote=None,position_report=None,adoption_preview=None)
        self.runtime_patch=patch.object(server,'TRADING',self.runtime);self.runtime_patch.start()

    def tearDown(self):
        self.runtime_patch.stop();test_connection.HttpTests.tearDown(self)

    def save(self,**fields):
        return self.request('/api/pairs/save',dict(name='同终端测试',type='mt5_mt5',short_symbol='GOLD-FUT',long_symbol='GOLD-SPOT',**fields))

    def test_presets_save_without_activation_or_exposing_account_config(self):
        config=server.load_config();config['binance'].update(api_key='SECRET-KEY',api_secret='SECRET-TOKEN')
        config['mt5']['account']='12345';config['mt5']['mcp_token']='PRIVATE-TOKEN';server.write_config(config)
        code,result=self.save();self.assertEqual(code,200,result)
        self.assertEqual(result['active_id'],'legacy');self.assertEqual(server.load_config(),config)
        text=json.dumps(result)+ (server.DATA/'combinations.json').read_text(encoding='utf-8')
        for secret in ('SECRET-KEY','SECRET-TOKEN','PRIVATE-TOKEN','12345'):self.assertNotIn(secret,text)

    def test_activation_persists_pair_and_isolates_credentials_without_arming(self):
        config=server.load_config();config['binance']['api_key']='local-key';server.write_config(config)
        _,result=self.save();profile=next(p for p in result['profiles'] if p['id']!='legacy')
        code,result=self.request('/api/pairs/activate',{'id':profile['id']});self.assertEqual(code,200,result)
        saved=server.load_config();self.assertEqual(saved['pair']['id'],profile['id'])
        self.assertEqual(saved['symbol'],'GOLD-FUT');self.assertEqual(saved['mt5']['symbol'],'GOLD-SPOT')
        self.assertEqual(saved['mt5']['adapter'],'native');self.assertFalse(saved['binance']['api_key'])
        self.assertFalse(self.runtime.engine.state['enabled']);self.runtime._disconnect_pair_resources.assert_called_once()
        self.assertEqual(self.request('/api/pairs')[1]['active_id'],profile['id'])

    def test_active_or_uncertain_groups_block_switch_without_writing_config(self):
        _,result=self.save();selected=next(p['id'] for p in result['profiles'] if p['id']!='legacy')
        original=server.load_config()
        for enabled,recovery,groups in ((True,False,[]),(False,True,[]),(False,False,[{'status':'open'}])):
            self.runtime.engine.state.update(enabled=enabled,recovery=recovery);self.runtime.engine.active.return_value=groups
            code,_=self.request('/api/pairs/activate',{'id':selected});self.assertEqual(code,400)
            self.assertEqual(server.load_config(),original)
        self.runtime._disconnect_pair_resources.assert_not_called()

    def test_edit_inactive_preset_preserves_its_parameters_and_magic(self):
        _,result=self.save();profile=next(p for p in result['profiles'] if p['id']!='legacy')
        config=server.load_config();config['strategy']['mt5_lots']=.03;server.write_config(config)
        code,result=self.save(id=profile['id']);self.assertEqual(code,200,result)
        edited=next(p for p in result['profiles'] if p['id']==profile['id'])
        for key in ('strategy','execution','costs'):self.assertEqual(edited[key],profile[key])

    def test_connecting_pair_blocks_activation_without_disconnecting_or_writing_config(self):
        _,result=self.save();selected=next(p['id'] for p in result['profiles'] if p['id']!='legacy')
        original=server.load_config();self.runtime._native_connection_pending.return_value=True
        code,result=self.request('/api/pairs/activate',{'id':selected})
        self.assertEqual(code,400);self.assertIn('仍在连接',result['error'])
        self.assertEqual(server.load_config(),original);self.runtime._disconnect_pair_resources.assert_not_called()

    def test_validation_failure_keeps_config_and_saved_presets(self):
        _,result=self.save();selected=next(p for p in result['profiles'] if p['id']!='legacy')
        original=copy.deepcopy(server.load_config());rows=(server.DATA/'combinations.json').read_bytes()
        with patch.object(server,'validate_config',return_value=['invalid test setting']):
            code,_=self.request('/api/pairs/activate',{'id':selected['id']});self.assertEqual(code,400)
        self.assertEqual(server.load_config(),original);self.assertEqual((server.DATA/'combinations.json').read_bytes(),rows)

    def activate_native(self):
        _, result = self.save()
        selected = next(p['id'] for p in result['profiles'] if p['id'] != 'legacy')
        self.assertEqual(self.request('/api/pairs/activate', {'id':selected})[0], 200)
        self.assertEqual(self.request('/api/config', {'mt5':{'adapter':'native'}, 'strategy':{'mt5_lots':.1}})[0], 200)

    def test_sizing_is_scoped_and_frozen_while_in_use(self):
        self.activate_native();pid=server.load_config()['pair']['id']
        change={'strategy':dict(pair_lot_mode='manual',pair_lots_b=.07)}
        self.assertEqual(self.request('/api/config',change)[0],200)
        self.runtime.engine.active.return_value=[{'status':'open'}]
        for patch_data in (dict(pair_lots_b=.08),dict(mt5_lots=.05),dict(pair_lot_mode='equal')):
            self.assertEqual(self.request('/api/config',{'strategy':patch_data})[0],400)
        self.runtime.engine.active.return_value=[]
        self.assertEqual(self.request('/api/pairs/activate',{'id':'legacy'})[0],200)
        self.assertNotIn('pair_lot_mode',server.load_config()['strategy'])
        self.assertEqual(self.request('/api/pairs/activate',{'id':pid})[0],200)
        self.assertEqual(server.load_config()['strategy']['pair_lots_b'],.07)

    def test_native_check_uses_one_bounded_probe_for_both_symbols_and_current_lots(self):
        from test_native_pair_probe import PairTerminal
        self.activate_native()
        with patch.object(server, 'run_probe', side_effect=lambda s: test_connection.connector.inspect_terminal(s, PairTerminal())) as probe, \
             patch.object(server, 'Terminal') as terminal:
            code, body = self.request('/api/mt5/check', {})
        self.assertEqual(code, 200); self.assertTrue(body['result']['pair_ready'], body)
        probe.assert_called_once(); terminal.assert_not_called()
        args = probe.call_args.args[0]
        self.assertEqual(args['pair_symbols'], ['GOLD-FUT','GOLD-SPOT']); self.assertEqual(args['pair_lots'], .1)
        self.assertEqual(self.request('/api/mt5/apply', {})[0], 200)
        saved = server.load_config()
        self.assertEqual(saved['mt5']['account'], '123'); self.assertEqual(saved['pair']['short_symbol'], 'GOLD-FUT')
        self.assertEqual(saved['mt5']['contract_size_oz'], 10)

    def test_failed_either_leg_cannot_apply_only_the_other_leg(self):
        from test_native_pair_probe import PairTerminal
        self.activate_native(); fake = PairTerminal(); fake.symbols.pop(0)
        with patch.object(server, 'run_probe', side_effect=lambda s: test_connection.connector.inspect_terminal(s, fake)):
            code, body = self.request('/api/mt5/check', {})
        self.assertEqual(code, 200); self.assertFalse(body['result']['pair_ready'])
        self.assertTrue(body['result']['pair_checks']['mt5']['passed'])
        before = server.load_config()
        self.assertEqual(self.request('/api/mt5/apply', {})[0], 400)
        self.assertEqual(server.load_config(), before)

    def test_short_symbol_or_lots_change_invalidates_native_probe(self):
        from test_native_pair_probe import PairTerminal
        self.activate_native()
        for change in ('short','lots','mode'):
            with patch.object(server, 'run_probe', side_effect=lambda s: test_connection.connector.inspect_terminal(s, PairTerminal())):
                self.request('/api/mt5/check', {})
            original = server.load_config(); changed = copy.deepcopy(original)
            if change == 'short': changed['pair']['short_symbol'] = 'GOLD-OTHER'; changed['symbol'] = 'GOLD-OTHER'
            elif change == 'lots': changed['strategy']['mt5_lots'] = .2
            else: changed['execution']['mode'] = 'live' if original['execution']['mode'] == 'paper' else 'paper'
            server.write_config(changed)
            self.assertEqual(self.request('/api/mt5/apply', {})[0], 400, change)
            server.write_config(original)

    def test_native_pair_never_treats_legacy_paper_probe_as_dual_symbol_check(self):
        self.activate_native()
        self.assertEqual(self.request('/api/config', {'mt5':{'adapter':'paper'}})[0], 200)
        with patch.object(server, 'run_probe') as native, patch.object(server, 'inspect_paper_terminal') as paper:
            code, body = self.request('/api/mt5/check', {})
        self.assertEqual(code, 200); self.assertFalse(body['result']['pair_ready'])
        self.assertIn('Windows 原生', body['result']['message'])
        native.assert_not_called(); paper.assert_not_called()
        self.assertEqual(self.request('/api/mt5/apply', {})[0], 400)


if __name__=='__main__':unittest.main()


class PairParameterIsolationTests(unittest.TestCase):
    request=PairProfilesHttpTests.request
    setUp=PairProfilesHttpTests.setUp
    tearDown=PairProfilesHttpTests.tearDown
    save=PairProfilesHttpTests.save
    def exchange_pair(self,name,venue='binance'):
        code,res=self.request('/api/pairs/save',dict(name=name,exchange=venue,type='exchange_mt5',
            short_symbol='XAU' if venue=='lighter' else 'XAUUSDT',long_symbol='XAUUSD'))
        self.assertEqual(code,200,res)
        pid=res['saved_id']
        code,res=self.request('/api/pairs/activate',dict(id=pid))
        self.assertEqual(code,200,res)
        return pid

    def test_auto_reuse_distinct_sets_picker_and_explicit_clear(self):
        a=dict(api_key='key-A',api_secret='secret-A')
        b=dict(api_key='key-B',api_secret='secret-B')
        self.assertEqual(self.request('/api/config',dict(binance=a,mt5=dict(account='101')))[0],200)
        first=self.exchange_pair('first')
        self.assertEqual(server.load_config()['binance']['api_secret'],'secret-A')
        self.assertFalse(server.load_config()['mt5']['account'])
        second=self.exchange_pair('second')
        self.assertEqual(server.load_config()['binance']['api_secret'],'secret-A')
        self.assertEqual(self.request('/api/config',dict(binance=b))[0],200)
        third=self.exchange_pair('third')
        displayed=self.request('/api/config')[1]['config']
        self.assertFalse(displayed['binance']['api_key'])
        self.assertEqual(len(displayed['credential_choices']),2)
        self.assertNotIn('secret-',json.dumps(displayed))
        pick=dict(expected_pair_id=third,source_id=second,exchange='binance')
        self.assertEqual(self.request('/api/pairs/reuse-credentials',dict(pick,expected_pair_id=first))[0],400)
        self.assertEqual(self.request('/api/pairs/reuse-credentials',pick)[0],200)
        self.assertEqual(server.load_config()['binance']['api_secret'],'secret-B')
        self.assertEqual(self.request('/api/pairs/reuse-credentials',dict(pick,source_id='legacy'))[0],400)
        self.assertEqual(self.request('/api/config',dict(clear_credentials=True))[0],200)
        self.assertEqual(self.request('/api/pairs/delete',dict(id=second))[0],200)
        self.assertEqual(self.request('/api/pairs/activate',dict(id=first))[0],200)
        self.assertEqual(server.load_config()['binance']['api_secret'],'secret-A')
        self.assertEqual(self.request('/api/pairs/activate',dict(id=third))[0],200)
        self.assertFalse(server.load_config()['binance']['api_secret'])
        self.assertEqual(len(self.request('/api/config')[1]['config']['credential_choices']),1)

    def test_lighter_reuses_identity_and_secret_together_without_leaking_to_binance(self):
        self.exchange_pair('L1','lighter')
        bundle=dict(account_index=0,api_key_index=9,api_private_key='a'*80)
        self.assertEqual(self.request('/api/config',dict(lighter=bundle))[0],200)
        other=self.exchange_pair('B')
        self.assertFalse(server.load_config()['lighter']['api_private_key'])
        dest=self.exchange_pair('L2','lighter')
        cfg=server.load_config()['lighter']
        for field,v in bundle.items():self.assertEqual(cfg[field],v)
        self.assertNotIn('a'*80,json.dumps(self.request('/api/config')[1]))
        self.assertEqual(self.request('/api/pairs/activate',dict(id=other))[0],200)
        self.assertEqual(self.request('/api/config',dict(binance=dict(api_key='partial')))[0],200)
        self.assertEqual(self.request('/api/pairs/activate',dict(id=dest))[0],200)
        self.assertEqual(self.request('/api/config',dict(binance=dict(api_key='other',api_secret='full')))[0],200)
        self.assertEqual(self.request('/api/pairs/activate',dict(id=other))[0],200)
        self.assertEqual(server.load_config()['binance']['api_key'],'partial')
        self.assertFalse(server.load_config()['binance']['api_secret'])

    def test_connections_switch_without_exposing_other_accounts_or_restoring_cleared_keys(self):
        a=server.load_config()
        a['mt5'].update(terminal_path='terminal-A',account='101',server='broker-A',mcp_token='token-A',volume_step=.1)
        a['binance'].update(api_key='key-A',api_secret='secret-A',proxy_url='http://127.0.0.1:7891')
        a['lighter'].update(account_index=444,api_private_key='a'*80)
        server.write_config(a)
        selected=self.save()[1]['saved_id']
        def switch(pid):
            code,r=self.request('/api/pairs/activate',dict(id=pid));self.assertEqual(code,200,r)
            self.assertNotIn('secret-A',json.dumps(r))
            return self.request('/api/config')[1]['config']
        b=switch(selected)
        for value in ('terminal-A','broker-A','token-A','key-A','secret-A','7891','_inactive_connections'):
            self.assertNotIn(value,json.dumps(b))
        self.assertIsNone(b['lighter']['account_index']);self.assertFalse(b['lighter']['api_private_key_configured'])
        self.assertEqual(self.request('/api/config',dict(expected_pair_id=selected,
            mt5=dict(account='202',server='broker-B',terminal_path='terminal-B'),binance=dict(api_key='key-B')))[0],200)
        restored=switch('legacy')
        self.assertEqual(restored['mt5'],a['mt5']);self.assertEqual(restored['binance']['api_secret'],'secret-A')
        self.assertEqual(server.load_config()['lighter'],a['lighter'])
        self.assertEqual(self.request('/api/config',dict(expected_pair_id=selected,clear_credentials=True))[0],400)
        self.assertEqual(self.request('/api/config',dict(expected_pair_id='legacy',clear_credentials=True))[0],200)
        b=switch(selected);self.assertEqual(b['mt5']['terminal_path'],'terminal-B');self.assertEqual(b['binance']['api_key'],'key-B')
        self.assertFalse(switch('legacy')['binance']['api_secret'])
        self.assertEqual(self.request('/api/pairs/delete',dict(id=selected))[0],200)
        self.assertNotIn('key-B',server.CONFIG_PATH.read_text())

    # Retain only setup/helpers; functional tests below exercise complete HTTP saves and switches.
    def test_parameters_roundtrip_independently_including_risk_and_direction(self):
        original=server.load_config();original['strategy']['mt5_lots']=.01
        original['risk_alerts']['mt5_warning_margin_level_percent']=230
        server.write_config(original)
        _,result=self.save();selected=next(p['id'] for p in result['profiles'] if p['id']!='legacy')
        self.assertEqual(self.request('/api/pairs/activate',{'id':selected})[0],200)
        patch_body={'expected_pair_id':selected,'strategy':{'mt5_lots':.03,'direction_mode':'auto','entry_spread_usd':12,'entry_lower_usd':3,'max_groups':3,'exit_confirmation_ticks':5},
                    'execution':{'poll_ms':500},'costs':{'mt5_short_commission_per_lot_side':7,'mt5_rebate_percent':30},
                    'risk_alerts':{'mt5_warning_margin_level_percent':300}}
        self.assertEqual(self.request('/api/config',patch_body)[0],200)
        native=server.load_config()
        self.assertEqual(self.request('/api/pairs/activate',{'id':'legacy'})[0],200)
        restored=server.load_config()
        for key in ('strategy','execution','costs','risk_alerts'):self.assertEqual(restored[key],original[key],key)
        self.assertEqual(self.request('/api/pairs/activate',{'id':selected})[0],200)
        restored=server.load_config()
        for key in ('strategy','execution','costs','risk_alerts'):self.assertEqual(restored[key],native[key],key)
        self.assertNotIn('expected_pair_id',restored)

    def test_delayed_old_pair_save_is_rejected_without_changing_parameters(self):
        original=server.load_config()
        code,result=self.request('/api/config',{'expected_pair_id':'other-pair','strategy':{'mt5_lots':.04}})
        self.assertEqual(code,400);self.assertIn('组合已切换',result['error'])
        self.assertEqual(server.load_config(),original)

    def test_profile_storage_failure_does_not_replace_active_config(self):
        _,result=self.save();selected=next(p['id'] for p in result['profiles'] if p['id']!='legacy')
        original=server.load_config()
        with patch.object(server,'atomic_write_json',side_effect=OSError('disk full')):
            code,result=self.request('/api/pairs/activate',{'id':selected})
        self.assertEqual(code,400);self.assertEqual(server.load_config(),original)
        self.runtime._disconnect_pair_resources.assert_not_called()

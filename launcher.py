"""Windows executable entry point, also usable from source on other platforms."""
import json
import sys
import threading
import urllib.request
import webbrowser


def main():
    if '--mt5-probe' in sys.argv:
        from mt5_connector import probe_main
        probe_main()
        return
    if '--mt5-worker' in sys.argv:
        from trading_brokers import worker_main
        worker_main()
        return
    from server import DATA, HOST, PORT, Handler, ThreadingHTTPServer, stop_legacy_paper_on_boot
    url = f'http://{HOST}:{PORT}/'
    # Explicit self-check for packaging; never connects MT5 or starts a server.
    if '--self-test' in sys.argv:
        from server import ROOT
        import MetaTrader5
        import lighter
        from lighter.signer_client import get_signer
        get_signer()  # Load packaged native library only; no account or network calls.
        import websockets.asyncio.client
        for name in ('index.html', 'app.js', 'workspace.js', 'pair-app.js', 'exchange-ui.js', 'pool-app.js', 'trading-app.js', 'quote-stream.js', 'spread-study.js', 'mt5/GoldPairQuotes.mq5', 'mt5/GoldPairQuotes.ex5', 'echarts.min.js', 'style.css', 'config.example.json'):
            if not (ROOT / name).is_file():
                raise RuntimeError('Missing bundled asset: ' + name)
        print('Bundled assets, MetaTrader5 and Lighter signer imports: OK')
        import time
        from execution_dispatch import dispatch_pair
        from trading_brokers import PaperBroker
        barrier=threading.Barrier(2)
        class SelfTestBroker(PaperBroker):
            def submit(self, order):
                barrier.wait(timeout=5)
                return super().submit(order)
        orders=[dict(id='self-test-'+leg,leg=leg,requested=1,reference=1) for leg in ('mt5','binance')]
        receipts=list(dispatch_pair(SelfTestBroker(),orders,time.monotonic()))
        if len(receipts)!=2 or any(r['result'].get('qty')!=1 for _,r in receipts):
            raise RuntimeError('Bundled parallel close self-test failed')
        print('Bundled parallel paper dispatch: OK')
        return
    stop_legacy_paper_on_boot()
    try:
        server = ThreadingHTTPServer((HOST, PORT), Handler)
    except OSError:
        try:
            with urllib.request.urlopen(url + 'api/status', timeout=2) as response:
                status = json.load(response)
            if status.get('app') == 'GoldPairLocal':
                active_data=status.get('data_directory')
                if active_data is None or str(DATA.resolve()).casefold()!=active_data.casefold():
                    print('Another GoldPairLocal process is already running with a different or unknown data directory.')
                    print('Close the running application and its console before changing the data directory.')
                    print('Requested data directory: ' + str(DATA))
                    return
                webbrowser.open(url)
                return
        except Exception:
            pass
        print(f'Port {PORT} is occupied. Close the conflicting app and retry.')
        if sys.stdin and sys.stdin.isatty():
            input('Press Enter to exit...')
        return
    print(f'GoldPairLocal: {url}\nLocal data: {DATA}\nKeep this window open. Ctrl+C exits.')
    threading.Timer(0.5, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == '__main__':
    main()

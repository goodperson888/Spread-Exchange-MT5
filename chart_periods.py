"""Display-only history budgets, shared by the UI service and read-only workers."""
MAX_WINDOW_MINUTES = 180 * 1440
PERIODS = {'M1': 60000, 'M5': 300000, 'M15': 900000, 'H1': 3600000}
RESOLUTIONS = {'M1': '1m', 'M5': '5m', 'M15': '15m', 'H1': '1h'}
MAX_POINTS = MAX_WINDOW_MINUTES // 60
PAGE_SIZE = 499
MAX_PAGES = (MAX_POINTS + PAGE_SIZE - 1) // PAGE_SIZE

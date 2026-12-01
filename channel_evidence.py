"""Fixed error fields for channel failures; never retain upstream error text."""
import math


SOURCES={'runtime','quote_intake','quote_history','exchange_rest','mt5_fallback','exchange_ws'}
CODES={'UNKNOWN','NETWORK','TIMEOUT','INVALID_RESPONSE','STORAGE_FULL','LIGHTER_PUBLIC',
       'LIGHTER_RATE_LIMIT','LIGHTER_REGION','FX_PUBLIC','BOOK_SEQUENCE_MISSING',
       'BOOK_SEQUENCE_GAP','BOOK_INVALID','BOOK_EMPTY','BOOK_CROSSED','BOOK_TIME_INVALID',
       'SUBSCRIPTION_FAILED','REGION_RESTRICTED'}
KINDS={'timeout','network','exchange','invalid_response','local_validation','storage','unknown'}
TYPES={'TimeoutError','ConnectionError','ConnectionResetError','ConnectionRefusedError',
       'BrokenPipeError','OSError','URLError','HTTPError','ApiError','ValueError','TypeError',
       'KeyError','JSONDecodeError','OperationalError','RuntimeError',
       'WebSocketTimeoutException','WebSocketConnectionClosedException',
       'WebSocketBadStatusException','WebSocketException','OTHER'}


def safe_failure(row):
    if not isinstance(row,dict):return {}
    result={}
    for key,allowed in (('source',SOURCES),('error_kind',KINDS),('exception_type',TYPES)):
        value=row.get(key)
        if isinstance(value,str) and value in allowed:result[key]=value
    code=row.get('error_code')
    if type(code) is int or (isinstance(code,str) and code in CODES):result['error_code']=code
    status=row.get('http_status')
    if type(status) is int and 100<=status<=599:result['http_status']=status
    return result


def failure_evidence(error,source='runtime'):
    if isinstance(error,ChannelError):return dict(error.failure)
    name=type(error).__name__
    code=getattr(error,'code',None);kind=getattr(error,'kind',None)
    if name in ('TimeoutError','WebSocketTimeoutException'):code,kind='TIMEOUT','timeout'
    elif name in ('ConnectionError','ConnectionResetError','ConnectionRefusedError','BrokenPipeError',
                  'URLError','WebSocketConnectionClosedException'):code,kind='NETWORK','network'
    elif name=='JSONDecodeError':code,kind='INVALID_RESPONSE','invalid_response'
    elif name=='OperationalError' and 'database or disk is full' in str(error).lower():
        code,kind='STORAGE_FULL','storage'
    status=getattr(error,'http_status',getattr(error,'status_code',None))
    if name=='HTTPError':status=getattr(error,'code',status)
    row=safe_failure(dict(source=source,error_code=code,error_kind=kind,exception_type=name,http_status=status))
    row.setdefault('error_code','UNKNOWN');row.setdefault('error_kind','unknown')
    row.setdefault('exception_type','OTHER')
    return row


class ChannelError(ValueError):
    """Carry immutable-at-publication evidence through the quote worker boundary."""
    def __init__(self,error,source='quote_intake',*,prefix=''):
        super().__init__(prefix+str(error))
        self.failure=failure_evidence(error,source)


def safe_interruptions(rows):
    if not isinstance(rows,(list,tuple)):return []
    result=[]
    for row in rows[-32:]:
        if not isinstance(row,dict):continue
        data=safe_failure(row)
        for key in ('time_ms','recovered_ms'):
            value=row.get(key)
            if (type(value) is int or (type(value) is float and math.isfinite(value))) and value>=0:data[key]=value
        if 'time_ms' in data:result.append(data)
    return result

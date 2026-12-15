"""Fixed error fields for channel failures; never retain upstream error text."""
import math


SOURCES={'runtime','quote_intake','quote_history','exchange_rest','mt5_fallback','exchange_ws'}
CODES={'UNKNOWN','NETWORK','TIMEOUT','INVALID_RESPONSE','STORAGE_FULL','LIGHTER_PUBLIC',
       'LIGHTER_RATE_LIMIT','LIGHTER_REGION','FX_PUBLIC','BOOK_SEQUENCE_MISSING',
       'BOOK_SEQUENCE_GAP','BOOK_INVALID','BOOK_EMPTY','BOOK_CROSSED','BOOK_TIME_INVALID',
       'SUBSCRIPTION_FAILED','REGION_RESTRICTED','REMOTE_CLOSE','EMPTY_MESSAGE',
       'UNEXPECTED_FRAME','MESSAGE_NOT_OBJECT','HEARTBEAT_TIMEOUT'}
KINDS={'timeout','network','exchange','invalid_response','local_validation','storage','unknown'}
TYPES={'TimeoutError','ConnectionError','ConnectionResetError','ConnectionRefusedError',
       'BrokenPipeError','OSError','URLError','HTTPError','ApiError','ValueError','TypeError',
       'KeyError','JSONDecodeError','OperationalError','RuntimeError',
       'WebSocketTimeoutException','WebSocketConnectionClosedException',
       'WebSocketBadStatusException','WebSocketException','WebSocketProtocolException',
       'WebSocketPayloadException','UnicodeDecodeError','SSLError','SSLCertVerificationError','gaierror','OTHER'}

STREAM_ENUMS={
    'phase':{'connect','subscribe','receive','decode','validate_message','heartbeat','book','callback','idle','reconnect','closed'},
    'payload_type':{'text','bytes','bytearray','other'},
    'payload_shape':{'empty','whitespace_prefix','object_like','array_like','markup_like','other'},
    'message_type':{'ping','pong','subscribed/order_book','update/order_book','error','other','missing'},
    'json_type':{'object','array','string','number','boolean','null','other'},
    'close_reason_category':{'timeout','shutdown','other'},
    'last_message_type':{'book_snapshot','book_update','application_ping','control_ping','control_pong','other'},
}
STREAM_COUNTS=('payload_length','close_reason_length','json_error_position','json_error_line',
    'json_error_column','decode_error_start','decode_error_end','connection_number',
    'data_messages','book_messages','same_price_messages','same_price_streak','book_offset','book_nonce','app_pings','client_pings','control_pings','control_pongs','expected_nonce','received_nonce','begin_nonce',
    'expected_offset','received_offset')
STREAM_TIMINGS=('connect_ms','subscribe_ms','connection_elapsed_ms','since_last_message_ms',
    'since_last_book_ms','message_gap_ms','retry_delay_ms','ping_interval_ms','ping_timeout_ms',
    'last_ping_ms','last_pong_ms','pending_ping_ms','heartbeat_rtt_ms',
    'connected_ms','last_message_ms','last_book_ms','book_gap_ms','max_book_gap_ms',
    'max_message_gap_ms','decode_ms','book_apply_ms','pong_age_ms','phase_started_ms','phase_age_ms')


def safe_stream_context(row):
    if not isinstance(row,dict):return {}
    result={}
    for key,allowed in STREAM_ENUMS.items():
        value=row.get(key)
        if isinstance(value,str) and value in allowed:result[key]=value
    for key in STREAM_COUNTS:
        value=row.get(key)
        if type(value) is int and 0<=value<2**64:result[key]=value
    for key in STREAM_TIMINGS:
        value=row.get(key)
        ceiling=2**53-1 if key in ('connected_ms','last_message_ms','last_book_ms','last_ping_ms','last_pong_ms','phase_started_ms') else 1e12
        if type(value) in (int,float) and 0<=value<=ceiling and math.isfinite(value):result[key]=value
    if type(row.get('opcode')) is int and row['opcode'] in (0,1,2,8,9,10):result['opcode']=row['opcode']
    if type(row.get('close_code')) is int and 0<=row['close_code']<65536:result['close_code']=row['close_code']
    for key in ('payload_empty','socket_connected'):
        if type(row.get(key)) is bool:result[key]=row[key]
    if type(row.get('os_error')) is int and -2**31<=row['os_error']<2**31:result['os_error']=row['os_error']
    return result


def stream_message_evidence(error,phase,opcode,payload,message):
    """Inspect at most 128 prefix units, only after failure; export no content."""
    result=dict(phase=phase,opcode=opcode,os_error=getattr(error,'errno',None))
    result['payload_type']={str:'text',bytes:'bytes',bytearray:'bytearray'}.get(type(payload),'other')
    if isinstance(payload,(str,bytes,bytearray)):
        result.update(payload_length=len(payload),payload_empty=not payload)
        head=payload[:128].lstrip()[:1]
        result['payload_shape']=('empty' if not payload else 'whitespace_prefix' if not head else
            'object_like' if head in ('{',b'{') else 'array_like' if head in ('[',b'[') else
            'markup_like' if head in ('<',b'<') else 'other')
        if opcode==8 and isinstance(payload,(bytes,bytearray)) and len(payload)>=2:
            result.update(close_code=int.from_bytes(payload[:2],'big'),close_reason_length=len(payload)-2)
            reason=bytes(payload[2:130]).lower()
            result['close_reason_category']=('timeout' if b'timeout' in reason or b'timed out' in reason else
                'shutdown' if b'shutdown' in reason else 'other')
    if phase not in ('connect','subscribe','receive','decode'):
        result['json_type']={dict:'object',list:'array',str:'string',int:'number',float:'number',
                             bool:'boolean',type(None):'null'}.get(type(message),'other')
    if isinstance(message,dict):
        kind=message.get('type')
        result['message_type']=kind if isinstance(kind,str) and kind in STREAM_ENUMS['message_type'] else 'missing' if kind is None else 'other'
    if phase=='decode':
        for field,attribute in (('json_error_position','pos'),('json_error_line','lineno'),
                ('json_error_column','colno'),('decode_error_start','start'),('decode_error_end','end')):
            result[field]=getattr(error,attribute,None)
    return safe_stream_context(result)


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
    elif name in ('JSONDecodeError','UnicodeDecodeError','WebSocketPayloadException',
                  'WebSocketProtocolException'):code,kind='INVALID_RESPONSE','invalid_response'
    elif name=='OperationalError' and 'database or disk is full' in str(error).lower():
        code,kind='STORAGE_FULL','storage'
    status=getattr(error,'http_status',getattr(error,'status_code',None))
    if name=='HTTPError':status=getattr(error,'code',status)
    row=safe_failure(dict(source=source,error_code=code,error_kind=kind,exception_type=name,http_status=status))
    row.setdefault('error_code','UNKNOWN');row.setdefault('error_kind','unknown')
    row.setdefault('exception_type','OTHER')
    return row


def request_cause(error,source='exchange_rest'):
    """Keep the typed urllib cause, never a URL, response body or error text."""
    reason=getattr(error,'reason',None)
    if isinstance(reason,BaseException):error=reason
    result=failure_evidence(error,source)
    if isinstance(error,(ValueError,TypeError)):
        result.update(error_code='INVALID_RESPONSE',error_kind='invalid_response')
    if isinstance(error,OSError) and result['error_code']=='UNKNOWN':
        result.update(error_code='NETWORK',error_kind='network')
    # DNS and TLS subclasses need their own fixed types rather than OTHER.
    name=type(error).__name__
    if name in ('gaierror','SSLError','SSLCertVerificationError'):
        result.update(exception_type=name,error_code='NETWORK',error_kind='network')
    return result


def stream_evidence(stream):
    """Allowlisted socket activity at the actual gap, without platform reads."""
    sample=stream.status() if callable(getattr(stream,'status',None)) else {}
    if not isinstance(sample,dict):sample={}
    activity=getattr(stream,'activity_snapshot',None)
    result=safe_stream_context(activity()) if callable(activity) else {}
    for key,allowed in (('state',{'idle','connecting','subscribed','streaming','reconnecting','unavailable','closed'}),
                        ('route',{'proxy','direct'})):
        if isinstance(sample.get(key),str) and sample[key] in allowed:result[key]=sample[key]
    if type(sample.get('reconnects')) is int and sample['reconnects']>=0:result['reconnects']=sample['reconnects']
    return result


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
        if isinstance(row.get('context'),dict):data['context']=safe_stream_context(row['context'])
        for key in ('time_ms','recovered_ms'):
            value=row.get(key)
            if (type(value) is int or (type(value) is float and math.isfinite(value))) and value>=0:data[key]=value
        if 'time_ms' in data:result.append(data)
    return result

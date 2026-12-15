"""Mechanical TAE1 input and TAF1 output transport; no mapper implementation."""
from __future__ import annotations
import struct,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'text'))
from tts_alignment_frames_layout import *

def u64(raw,at):return struct.unpack_from('<Q',raw,at)[0]
def put(raw,at,value):struct.pack_into('<Q',raw,at,value)

def encode_events(events):
    """Encode flat original event fields with exact (owner,generation,serial) IDs."""
    rows=bytearray(EVENT_HEADER_BYTES+len(events)*EVENT_ROW_BYTES);pool=bytearray()
    def span(at,value):
        if value is None:return
        raw=value.encode('utf-8');put(rows,at,len(pool));put(rows,at+8,len(raw));pool.extend(raw)
    for i,item in enumerate(events):
        at=EVENT_HEADER_BYTES+i*EVENT_ROW_BYTES;kind=item['kind']
        def field(name,value):put(rows,at+EVENT_FIELDS[name],value)
        def string(name,value):span(at+EVENT_SPANS[name],value)
        field('kind',EVENT_KINDS[kind])
        for name,value in zip(('context_owner','context_generation','context_serial'),item['context']):field(name,value)
        if kind!='unmatched':
            field('segment_present',1)
            for name,value in zip(('segment_owner','segment_generation','segment_serial'),item['segment']):field(name,value)
        field('pts_ns',item['pts']);field('outcome',SYNTHESIS_OUTCOME[item['outcome']])
        field('audio_present',item['audio_offset'] is not None)
        if item['audio_offset'] is not None:field('audio_offset_ns',item['audio_offset'])
        field('timed_spaces',item['timed_spaces']);string('aggregated_by',item['aggregated_by'])
        if kind=='promoted':
            field('word_present',1);field('source_present',1)
            string('synthesis',item['tts']);string('display',item['display']);string('original',item['original'])
        elif kind in ('word','unreported'):
            for name,key in [('append','append'),('spaces','spaces'),('complete','complete'),('suppress','suppress'),
                             ('completion_generation','generation'),('display_pos','display_pos'),('raw_pos','raw_pos')]:field(name,item[key])
            field('evidence',ALIGNMENT_EVIDENCE[item['evidence']])
            for name,present,key in [('synthesis','word_present','word'),('original','source_present','source'),('overflow','overflow_present','overflow')]:
                field(present,item[key] is not None);string(name,item[key])
            source_span=item['source_span'];field('source_span_present',source_span is not None)
            if source_span is not None:field('source_start',source_span[0]);field('source_end',source_span[1])
        elif kind=='progress':
            field('evidence',ALIGNMENT_EVIDENCE[item['evidence']])
            for name in ('display','accumulated','remaining'):string(name,item[name])
        elif kind=='skipped':
            field('source_present',1);string('display',item['display']);string('original',item['original'])
            field('destination_present',item['destination'] is not None);string('destination',item['destination'])
        else:
            field('word_present',1);string('synthesis',item['word'])
        if kind!='promoted':
            field('inner_pts_present',item['inner_pts'] is not None)
            if item['inner_pts'] is not None:field('inner_pts',item['inner_pts'])
    for at,value in [(0,EVENT_MAGIC),(8,len(rows)),(16,len(events)),(24,EVENT_ROW_BYTES),(32,len(pool)),(40,1)]:put(rows,at,value)
    return bytes(rows),bytes(pool)

def decode_frames(rows,pool,*,id_base=0,name_bases=None):
    """Decode native fields. Bases are explicit observational offsets.

    A supplied name_bases mapping contains per-class numeric offsets; absent
    entries are zero. The mapping is never mutated and no IDs are invented.
    """
    rows=bytes(rows);pool=bytes(pool)
    assert len(rows)>=FRAME_HEADER_BYTES and u64(rows,0)==FRAME_MAGIC
    used,count,rowbytes,poolused,prefix,version,reserved=struct.unpack_from('<7Q',rows,8)
    assert rowbytes==FRAME_ROW_BYTES and used==FRAME_HEADER_BYTES+count*rowbytes and used<=len(rows)
    assert prefix<=poolused<=len(pool) and version==1 and reserved==0
    output=[]
    for i in range(count):
        at=FRAME_HEADER_BYTES+i*rowbytes
        def field(name):return u64(rows,at+FRAME_FIELDS[name])
        def string(name):
            offset,size=struct.unpack_from('<2Q',rows,at+FRAME_SPANS[name])
            assert offset<=poolused and size<=poolused-offset
            return pool[offset:offset+size].decode('utf-8')
        kind=field('kind');assert kind<4
        name=string('name');nameclass,ordinal=name.rsplit('#',1);ordinal=int(ordinal)
        assert nameclass==FRAME_CLASSES[kind] and ordinal==field('name_ordinal')
        assert name==nameclass+'#'+str(ordinal)
        identity=field('id')-id_base
        anchor=field('segment_id')-id_base if field('segment_present') else None
        raw=string('raw') if field('raw_present') else None
        context=string('context_id')
        if kind in (0,1):
            payload=dict(text=dict(text=string('text'),skip_tts=bool(field('skip_tts')) if field('skip_tts_present') else None,
                includes_inter_frame_spaces=bool(field('spaces')),append_to_context=bool(field('append'))),
                aggregated_by=string('aggregated_by'),context_id=context,raw_text=raw,will_be_spoken=bool(field('will_be_spoken')))
        elif kind==2:
            payload=dict(segment_id=anchor,context_id=context,text=string('text'),aggregated_by=string('aggregated_by'),
                         accumulated_text=string('accumulated'),remaining_text=string('remaining'))
        else:
            payload=dict(context_id=context,segment_id=anchor,evidence=['unreported','unmatched','resynchronized'][field('diagnostic_evidence')],
                synthesis_text=string('text'),original_text=raw,
                source_span=dict(start=field('source_start'),end=field('source_end')) if field('source_span_present') else None,
                display_position=field('display_pos') if field('display_present') else None,
                synthesis_outcome=['pending','succeeded'][field('outcome')])
        metadata=dict(segment_id=anchor,alignment_evidence='provider_report') if field('provider_metadata') else {}
        output.append(dict(id=identity,name_class=nameclass,name_index=ordinal-(name_bases or {}).get(nameclass,0),
            kind=['aggregate','word','progress','diagnostic'][kind],payload=payload,pts=field('pts_ns'),
            pipeline_pts=bool(field('flags') & FRAME_FLAG_PIPELINE_PTS),metadata=metadata,
            audio_offset_bits=field('audio_offset_bits') if field('audio_present') else None,
            transport_source=None,transport_destination=string('destination') if field('destination_present') else None,
            broadcast_sibling_id=None,interruptible=bool(field('flags') & FRAME_FLAG_INTERRUPTIBLE)))
    return output

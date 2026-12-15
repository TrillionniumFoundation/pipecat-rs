"""Frozen typed byte layouts shared by the native TTS owner and frame mapper.

This file describes transport only. Identity issuance, conversion, retirement,
and floating-point metadata calculations execute in generated HIA.
"""
MAX_EXTENT=1048576
EVENT_MAGIC=0x31454154
EVENT_HEADER_BYTES=64
EVENT_ROW_BYTES=384
EVENT_HEADER={'magic':0,'used':8,'count':16,'row_bytes':24,'pool_used':32,'version':40,'reserved0':48,'reserved1':56}
EVENT_KINDS={'promoted':0,'word':1,'unreported':2,'progress':3,'skipped':4,'unmatched':5}
EVENT_FIELDS={
    'kind':0,'context_owner':8,'context_generation':16,'context_serial':24,
    'segment_present':32,'segment_owner':40,'segment_generation':48,'segment_serial':56,
    'pts_ns':64,'outcome':72,'audio_present':80,'audio_offset_ns':88,'timed_spaces':96,
    'append':104,'spaces':112,'evidence':120,'complete':128,'suppress':136,
    'completion_generation':144,'display_pos':152,'raw_pos':160,
    'source_span_present':168,'source_start':176,'source_end':184,
    'inner_pts_present':192,'inner_pts':200,
    'word_present':336,'source_present':344,'overflow_present':352,'destination_present':360,
    'reserved0':368,'reserved1':376,
}
EVENT_SPANS={'synthesis':208,'display':224,'original':240,'overflow':256,
             'accumulated':272,'remaining':288,'destination':304,'aggregated_by':320}
ALIGNMENT_EVIDENCE={'ProviderReport':0,'Resynchronized':1,'UnreportedRemainder':2,'AlreadyComplete':3}
SYNTHESIS_OUTCOME={'Pending':0,'Succeeded':1}

FRAME_MAGIC=0x31464154
FRAME_HEADER_BYTES=64
FRAME_ROW_BYTES=320
FRAME_HEADER={'magic':0,'used':8,'count':16,'row_bytes':24,'pool_used':32,
              'event_pool_prefix':40,'version':48,'reserved':56}
FRAME_KINDS={'aggregate':0,'word':1,'progress':2,'diagnostic':3}
FRAME_CLASSES=['AggregatedTextFrame','TTSTextFrame','AggregatedTextProgressFrame','NativeTtsAlignmentDiagnosticFrame']
FRAME_FIELDS={
    'kind':0,'id':8,'name_ordinal':16,'pts_ns':24,'flags':32,
    'segment_present':40,'segment_id':48,'audio_present':56,'audio_offset_bits':64,
    'outcome':72,'diagnostic_evidence':80,'display_present':88,'display_pos':96,
    'source_span_present':104,'source_start':112,'source_end':120,
    'append':128,'spaces':136,'skip_tts_present':144,'skip_tts':152,
    'will_be_spoken':160,'raw_present':168,'destination_present':176,'provider_metadata':184,
}
FRAME_SPANS={'name':192,'text':208,'raw':224,'aggregated_by':240,'context_id':256,
             'accumulated':272,'remaining':288,'destination':304}
FRAME_FLAG_PIPELINE_PTS=1
FRAME_FLAG_INTERRUPTIBLE=2
DIAGNOSTIC_EVIDENCE={'Unreported':0,'Unmatched':1,'Resynchronized':2}

IDENTITY_MAGIC=0x314f4449
IDENTITY_BYTES=80
IDENTITY_FIELDS={'magic':0,'version':8,'used':16,'next_context_owner':24,'next_frame':32,
                 'aggregate_name':40,'word_name':48,'progress_name':56,'diagnostic_name':64,'reserved':72}
MAPPER_MAGIC=0x314d4654
MAPPER_HEADER_BYTES=128
ANCHOR_ROW_BYTES=40
MAPPER_FIELDS={'magic':0,'used':8,'version':16,'context_owner':24,'context_generation':32,
               'context_serial':40,'max_anchors':48,'append':56,'context_offset':64,'context_length':72,
               'anchors_offset':80,'anchor_count':88,'reserved0':96,'reserved1':104,'reserved2':112,'reserved3':120}
ANCHOR_FIELDS={'owner':0,'generation':8,'serial':16,'frame_id':24,'source_part':32}
ERRORS={'BAD_INPUT':0x80001901,'BAD_STATE':0x80001902,'SMALL':0x80001903,'ALLOC':0x80001904,
        'PROFILE':0x80001905,'INTERNAL':0x80001906,
        'INVALID_LIMITS':0x80001911,'UNKNOWN_CONTEXT':0x80001912,'UNKNOWN_SEGMENT':0x80001913,
        'FRAME_ANCHORS':0x80001914,'IDENTITY_EXHAUSTED':0x80001915}

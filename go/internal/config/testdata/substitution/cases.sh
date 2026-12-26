#!/bin/sh
# Writes every <case>.in (and the few <case>.env) of this directory. Inputs are written with
# printf so that byte cases (BOM, invalid UTF-8) and missing final newlines are exact.
# Usage: ./cases.sh
set -eu
cd "$(dirname "$0")"
c() { printf "$2" >"$1.in"; }

c var_plain 'k: ${A}\n'
c var_inline 'k: x${A}y\n'
c var_twice 'k: ${A}${A}\n'
c var_unset 'k: ${UNSET}\n'
c var_unset_default 'k: ${UNSET:-def}\n'
c var_secret 'password: ${SECRET}\n'
c def_colon 'k: ${UNSET:-a:b}\n'
c def_brace 'k: ${UNSET:-a}b}\n'
c def_spaced 'k: ${UNSET:- spaced value }\n'
c def_dash 'k: ${UNSET:--x}\n'
c def_empty 'k: ${UNSET:-}\n'
c def_nested_default 'k: ${UNSET:-${UNSET2:-c}}\n'
c def_nested_suffix 'k: ${UNSET:-${A}x}\n'
c def_empty_name 'k: ${:-d}\n'
c empty_plain 'k: ${EMPTY}\n'
c empty_default 'k: ${EMPTY:-def}\n'
c esc_var 'k: $${A}\n'
c esc_triple 'k: $$${A}\n'
c esc_quad 'k: $$$${A}\n'
c esc_unset 'k: $${UNSET}\n'
c esc_default 'k: $${A:-x}\n'
c esc_unterminated 'k: $${A\n'
c esc_double 'k: $$\n'
c esc_lone 'k: a$b\n'
c esc_end 'k: a$'
c esc_bare 'k: $A\n'
c esc_after_var 'k: ${A}$\n'
c esc_at_start '$${A}\n'
c esc_then_var 'k: $${A} ${A}\n'
c esc_value_then_escape 'k: ${ESC}$${A}\n'
c esc_value_twice 'k: ${V}${V}\n'
printf 'X=x\nV=$${X}$${X}\n' >esc_value_twice.env
c val_grows_then_escape 'k: ${REF}$${A}\n'
c val_shrinks_then_escape 'k: ${L}$${A}\n'
printf 'A=alpha\nEMPTY=\nL=${EMPTY}\n' >val_shrinks_then_escape.env
c val_nested_shrinks_then_escape 'k: ${W}$${A}\n'
printf 'A=alpha\nEMPTY=\nL=${EMPTY}\nW=${L}${L}$${A}\n' >val_nested_shrinks_then_escape.env
c nest_default_var 'k: ${UNSET:-${A}}\n'
c nest_default_unset 'k: ${UNSET:-${UNSET2}}\n'
c nest_name 'k: ${${NAME_OF_A}}\n'
printf 'A=alpha\nNAME_OF_A=A\n' >nest_name.env
c nest_set_default_unset 'k: ${A:-${UNSET}}\n'
c val_ref 'k: ${REF}\n'
c val_esc 'k: ${ESC}\n'
c val_dollar 'k: ${DOLLAR}\n'
c val_colon 'k: ${COLON}\n'
c val_brace 'k: ${BRACE}\n'
c val_tail 'k: ${TAIL}{A}\n'
printf 'A=alpha\nTAIL=x$\n' >val_tail.env
c cyc_pair 'k: ${CYC1}\n'
c cyc_self 'k: ${SELF}\n'
c cyc_after_text 'a: ${A}\nc: ${CYC1}\n'
c cyc_after_escape 'a: $${A}\nc: ${CYC1}\n'
c cyc_second_pass 'p: ${SECRET}\nc: $${CYC1}\n'
c odd_unterminated 'k: ${A\n'
c odd_empty 'k: ${}\n'
c odd_spaces 'k: ${ A }\n'
c odd_extra_brace 'k: ${A:-x}}\n'
c odd_dot 'k: ${A.B}\n'
c odd_dash 'k: ${A-B}\n'
c odd_digit 'k: ${1A}\n'
c odd_space_inside 'k: ${A B}\n'
c odd_unicode 'k: ${\303\251}\n'
c place_comment '# a ${A} comment\nk: v\n'
c place_comment_unset '# a ${UNSET} comment\nk: v\n'
c place_squote "k: '\${A}'\n"
c place_dquote 'k: "${A}"\n'
c place_key '${A}: 1\n'
c place_multiline 'k: ${A\n}\n'
c secret_then_unset 'p: ${SECRET}\nk: ${UNSET}\n'
c realistic 'segmentCountPerNode: ${REAPER_SEGMENT_COUNT_PER_NODE}\nstorageType: ${REAPER_STORAGE_TYPE}\nscheduleRetryDelay: ${REAPER_SCHEDULE_RETRY_DELAY:-PT1H}\n'
printf 'REAPER_SEGMENT_COUNT_PER_NODE=64\nREAPER_STORAGE_TYPE=memory\n' >realistic.env
c no_dollar 'k: v\n'
c empty_file ''
c bytes_bom '\357\273\277k: ${A}\n'
c bytes_ff 'k: \377${A}\n'
c bytes_cont 'k: \200\200${A}\n'
c bytes_trunc3 'k: \342\202${A}\n'
c bytes_trunc4 'k: \360\237\230x\n'
c bytes_surrogate 'k: \355\240\200x\n'
c bytes_overlong 'k: \300\257x\n'
c bytes_toolarge 'k: \364\220\200\200x\n'
c bytes_fe 'k: \376\376x\n'
c bytes_emoji 'k: \360\237\230\200${A}\n'

# Java's UTF-8 decoder (String(byte[], UTF_8), JDK 17) at the end of the input.
c bytes_end_c2 'k: \302'
c bytes_end_e2 'k: \342'
c bytes_end_e2_82 'k: \342\202'
c bytes_end_e0_80 'k: \340\200'
c bytes_end_f0 'k: \360'
c bytes_end_f0_9f 'k: \360\237'
c bytes_end_f0_9f_98 'k: \360\237\230'
c bytes_end_f0_80 'k: \360\200'
c bytes_end_f4_90 'k: \364\220'
c bytes_end_f0_9f_41 'k: \360\237A'
c bytes_end_f8 'k: \370'
c bytes_end_f4_8f 'k: \364\217'

# Every lead byte 0x80-0xff, followed by up to three bytes from a few classes, one per line.
oct() { printf '\\%03o' "$1"; }
{
  for lead in $(seq 128 255); do
    for b2 in '' 128 143 144 159 160 191 192 65; do
      for b3 in '' 128 191 65; do
        for b4 in '' 128 65; do
          s=$(oct "$lead")
          [ -n "$b2" ] && s="$s$(oct "$b2")"
          [ -n "$b3" ] && s="$s$(oct "$b3")"
          [ -n "$b4" ] && s="$s$(oct "$b4")"
          printf "$s|\n"
        done
      done
    done
  done
} >bytes_many.in

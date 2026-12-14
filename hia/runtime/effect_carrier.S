# Linux x86-64 mechanical effect carrier. Ownership decisions stay in
# effect_owner.hia. This file is explicitly assembled, not HIA code generation.
# Private launch ABI: input fd 0, output fd 1, cancellation fd 3, report fd 4.
.intel_syntax noprefix

.section .text
.global _start
.type _start, @function
_start:
    and rsp, -16
    xor edi, edi
    call .Lnonblocking
    mov edi, 1
    call .Lnonblocking
    mov edi, 3
    call .Lnonblocking
    mov edi, 4
    call .Lnonblocking

    # Observe EPIPE as a result, instead of terminating before HIA retirement.
    mov eax, 13
    mov edi, 13
    lea rsi, [rip + .Lignore_pipe]
    xor edx, edx
    mov r10d, 8
    syscall
    test rax, rax
    jnz abort
    # The no-op handler deliberately omits SA_RESTART, for real EINTR tests.
    mov eax, 13
    mov edi, 10
    lea rsi, [rip + .Linterrupt_action]
    xor edx, edx
    mov r10d, 8
    syscall
    test rax, rax
    jnz abort

    lea rdi, [rip + .Lstate]
    mov esi, 256
    lea rdx, [rip + .Lrequest]
    mov ecx, 64
    mov r8d, 1000000000
    call pc_effect_owner_init
    test rax, rax
    jnz abort

.Ldispatch:
    lea rdi, [rip + .Lresult]
    xor eax, eax
    mov ecx, 8
    rep stosq
    mov rax, qword ptr [rip + .Lrequest]
    mov qword ptr [rip + .Lresult], rax
    mov rdx, qword ptr [rip + .Lrequest + 8]
    mov qword ptr [rip + .Lresult + 8], rdx
    cmp rax, 1
    je .Lclock
    cmp rax, 2
    je .Lread
    cmp rax, 3
    je .Lwrite
    cmp rax, 4
    je .Lpoll
    cmp rax, 5
    je .Lcancel
    cmp rax, 6
    je .Lclose
    cmp rax, 7
    je .Ldone
    jmp abort

.Lclock:
    mov eax, 228
    mov edi, 1
    lea rsi, [rip + .Ltimespec]
    syscall
    mov qword ptr [rip + .Lresult + 16], rax
    test rax, rax
    jnz .Lobserve
    mov rax, qword ptr [rip + .Ltimespec]
    test rax, rax
    js abort
    mov r8, qword ptr [rip + .Ltimespec + 8]
    cmp r8, 1000000000
    jae abort
    mov ecx, 1000000000
    mul rcx
    test rdx, rdx
    jnz abort
    add rax, r8
    jc abort
    mov qword ptr [rip + .Lresult + 24], rax
    jmp .Lobserve

.Lread:
    cmp qword ptr [rip + .Lrequest + 16], 0
    jne abort
    cmp qword ptr [rip + .Lrequest + 24], 0
    jne abort
    mov rdx, qword ptr [rip + .Lrequest + 32]
    test rdx, rdx
    jz abort
    cmp rdx, 65536
    ja abort
    xor eax, eax
    xor edi, edi
    lea rsi, [rip + .Lpayload]
    syscall
    jmp .Lstatus

.Lwrite:
    cmp qword ptr [rip + .Lrequest + 16], 1
    jne abort
    mov rax, qword ptr [rip + .Lrequest + 24]
    cmp rax, 65536
    ja abort
    mov ecx, 65536
    sub rcx, rax
    mov rdx, qword ptr [rip + .Lrequest + 32]
    test rdx, rdx
    jz abort
    cmp rdx, rcx
    ja abort
    lea rsi, [rip + .Lpayload]
    add rsi, rax
    mov eax, 1
    mov edi, 1
    syscall
    jmp .Lstatus

.Lpoll:
    mov r8, qword ptr [rip + .Lrequest + 40]
    test r8, r8
    jz abort
    cmp r8, 7
    ja abort
    mov rdx, qword ptr [rip + .Lrequest + 48]
    cmp rdx, 60000
    ja abort
    # struct pollfd: signed int fd, short events, short revents.
    mov dword ptr [rip + .Lpollfds], -1
    mov dword ptr [rip + .Lpollfds + 4], 0
    mov dword ptr [rip + .Lpollfds + 8], -1
    mov dword ptr [rip + .Lpollfds + 12], 0
    mov dword ptr [rip + .Lpollfds + 16], -1
    mov dword ptr [rip + .Lpollfds + 20], 0
    test r8b, 1
    jz .Lpoll_output
    mov dword ptr [rip + .Lpollfds], 0
    mov word ptr [rip + .Lpollfds + 4], 1
.Lpoll_output:
    test r8b, 2
    jz .Lpoll_cancel
    mov dword ptr [rip + .Lpollfds + 8], 1
    mov word ptr [rip + .Lpollfds + 12], 4
.Lpoll_cancel:
    test r8b, 4
    jz .Lpoll_call
    mov dword ptr [rip + .Lpollfds + 16], 3
    mov word ptr [rip + .Lpollfds + 20], 1
.Lpoll_call:
    mov eax, 7
    lea rdi, [rip + .Lpollfds]
    mov esi, 3
    syscall
    mov qword ptr [rip + .Lresult + 16], rax
    test rax, rax
    jle .Lobserve
    xor ecx, ecx
    movzx r8d, word ptr [rip + .Lpollfds + 6]
    movzx r9d, word ptr [rip + .Lpollfds + 14]
    movzx r10d, word ptr [rip + .Lpollfds + 22]
    mov eax, r8d
    or eax, r9d
    or eax, r10d
    test eax, 32
    jz .Lpoll_ready_input
    or ecx, 8
.Lpoll_ready_input:
    test r8d, 25
    jz .Lpoll_ready_output
    or ecx, 1
.Lpoll_ready_output:
    test r9d, 28
    jz .Lpoll_ready_cancel
    or ecx, 2
.Lpoll_ready_cancel:
    test r10d, 25
    jz .Lpoll_ready_done
    or ecx, 4
.Lpoll_ready_done:
    mov qword ptr [rip + .Lresult + 32], rcx
    jmp .Lobserve

.Lcancel:
    cmp qword ptr [rip + .Lrequest + 16], 2
    jne abort
    cmp qword ptr [rip + .Lrequest + 24], 0
    jne abort
    cmp qword ptr [rip + .Lrequest + 32], 1
    jne abort
    xor eax, eax
    mov edi, 3
    lea rsi, [rip + .Lcancel_byte]
    mov edx, 1
    syscall
    jmp .Lstatus

.Lclose:
    mov rdi, qword ptr [rip + .Lrequest + 16]
    cmp rdi, 2
    ja abort
    jb .Lclose_call
    mov edi, 3
.Lclose_call:
    mov eax, 3
    syscall
    # Linux close is never retried: its descriptor can already be retired.
.Lstatus:
    mov qword ptr [rip + .Lresult + 16], rax
.Lobserve:
    lea rdi, [rip + .Lstate]
    mov esi, 256
    lea rdx, [rip + .Lresult]
    mov ecx, 64
    lea r8, [rip + .Lrequest]
    mov r9d, 64
    sub rsp, 16
    lea rax, [rip + .Lreport]
    mov qword ptr [rsp], rax
    mov qword ptr [rsp + 8], 160
    call pc_effect_owner_step
    add rsp, 16
    test rax, rax
    jnz abort
    jmp .Ldispatch

.Ldone:
    cmp qword ptr [rip + .Lrequest + 16], 3
    jne abort
    cmp qword ptr [rip + .Lrequest + 24], 0
    jne abort
    cmp qword ptr [rip + .Lrequest + 32], 160
    jne abort
    cmp qword ptr [rip + .Lrequest + 56], 255
    ja abort
    # Trusted best-effort observation only. It has no payload acknowledgement
    # meaning and cannot delay retirement on a full/broken observer pipe.
    mov eax, 1
    mov edi, 4
    lea rsi, [rip + .Lreport]
    mov edx, 160
    syscall
    mov rdi, qword ptr [rip + .Lrequest + 56]
    mov eax, 231
    syscall
    ud2
.size _start, .-_start

.Lnonblocking:
    mov eax, 72
    mov esi, 3
    xor edx, edx
    syscall
    test rax, rax
    js abort
    mov rdx, rax
    or edx, 2048
    mov eax, 72
    mov esi, 4
    syscall
    test rax, rax
    js abort
    ret

.Linterrupt_handler:
    ret
.Lsignal_return:
    mov eax, 15
    syscall
    ud2

.global abort
.type abort, @function
abort:
    mov edi, 70
    mov eax, 231
    syscall
    ud2
.size abort, .-abort

.section .rodata
.balign 8
.Lignore_pipe:
    .quad 1, 0, 0, 0
.Linterrupt_action:
    .quad .Linterrupt_handler, 0x04000000, .Lsignal_return, 0

.section .bss
.balign 64
.Lstate:
    .skip 256
.Lrequest:
    .skip 64
.Lresult:
    .skip 64
.Lreport:
    .skip 160
.Lpayload:
    .skip 65536
.Lcancel_byte:
    .skip 8
.Ltimespec:
    .skip 16
.Lpollfds:
    .skip 24

.section .note.GNU-stack,"",@progbits


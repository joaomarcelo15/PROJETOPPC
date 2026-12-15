#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <mpi.h>

#define NUM_PROCESSOS 3
#define TAMANHO_FILA 5
#define TAG_CLOCK 0

typedef struct Clock {
    int p[NUM_PROCESSOS];
} Clock;

typedef struct Mensagem {
    int processo;
    Clock clock;
} Mensagem;

typedef struct Fila {
    Mensagem itens[TAMANHO_FILA];
    int inicio;
    int fim;
    int quantidade;
    int fechada;
    pthread_mutex_t mutex;
    pthread_cond_t nao_cheia;
    pthread_cond_t nao_vazia;
} Fila;

static const int RECEBIMENTOS_ESPERADOS[NUM_PROCESSOS] = {4, 4, 3};

static int meu_rank;
static Fila fila_recepcao;
static Fila fila_envio;

static void Falha(const char *operacao, int codigo) {
    fprintf(stderr, "[P%d] Erro em %s (codigo %d)\n", meu_rank, operacao, codigo);
    MPI_Abort(MPI_COMM_WORLD, EXIT_FAILURE);
    exit(EXIT_FAILURE);
}

static void VerificaMPI(int codigo, const char *operacao) {
    if (codigo != MPI_SUCCESS)
        Falha(operacao, codigo);
}

static void VerificaPthread(int codigo, const char *operacao) {
    if (codigo != 0)
        Falha(operacao, codigo);
}

static void IniciaFila(Fila *fila) {
    fila->inicio = 0;
    fila->fim = 0;
    fila->quantidade = 0;
    fila->fechada = 0;
    VerificaPthread(pthread_mutex_init(&fila->mutex, NULL), "pthread_mutex_init");
    VerificaPthread(pthread_cond_init(&fila->nao_cheia, NULL), "pthread_cond_init");
    VerificaPthread(pthread_cond_init(&fila->nao_vazia, NULL), "pthread_cond_init");
}

static void DestroiFila(Fila *fila) {
    pthread_mutex_destroy(&fila->mutex);
    pthread_cond_destroy(&fila->nao_cheia);
    pthread_cond_destroy(&fila->nao_vazia);
}

static void Enfileira(Fila *fila, const Mensagem *msg) {
    pthread_mutex_lock(&fila->mutex);

    while (fila->quantidade == TAMANHO_FILA)
        pthread_cond_wait(&fila->nao_cheia, &fila->mutex);

    fila->itens[fila->fim] = *msg;
    fila->fim = (fila->fim + 1) % TAMANHO_FILA;
    fila->quantidade++;

    pthread_cond_signal(&fila->nao_vazia);
    pthread_mutex_unlock(&fila->mutex);
}

static int Desenfileira(Fila *fila, Mensagem *msg) {
    pthread_mutex_lock(&fila->mutex);

    while (fila->quantidade == 0) {
        if (fila->fechada) {
            pthread_mutex_unlock(&fila->mutex);
            return 0;
        }
        pthread_cond_wait(&fila->nao_vazia, &fila->mutex);
    }

    *msg = fila->itens[fila->inicio];
    fila->inicio = (fila->inicio + 1) % TAMANHO_FILA;
    fila->quantidade--;

    pthread_cond_signal(&fila->nao_cheia);
    pthread_mutex_unlock(&fila->mutex);
    return 1;
}

static void FechaFila(Fila *fila) {
    pthread_mutex_lock(&fila->mutex);
    fila->fechada = 1;
    pthread_cond_broadcast(&fila->nao_vazia);
    pthread_mutex_unlock(&fila->mutex);
}

void PrintClock(const char *acao, Clock *clock) {
    printf("[Atualizado por P%d] %s -> Clock = (%d,%d,%d)\n",
           meu_rank, acao, clock->p[0], clock->p[1], clock->p[2]);
    fflush(stdout);
}

void Event(Clock *clock) {
    clock->p[meu_rank]++;
    PrintClock("Evento interno", clock);
}

void Send(int dest, Clock *clock) {
    Mensagem msg;

    clock->p[meu_rank]++;
    msg.processo = dest;
    msg.clock = *clock;
    Enfileira(&fila_envio, &msg);

    PrintClock("Envio de mensagem", clock);
}

void Receive(Clock *clock) {
    Mensagem msg;

    if (!Desenfileira(&fila_recepcao, &msg)) {
        fprintf(stderr, "[P%d] RECEIVE chamado sem mensagens a receber\n", meu_rank);
        Falha("Receive", 0);
    }

    clock->p[meu_rank]++;
    for (int i = 0; i < NUM_PROCESSOS; i++) {
        if (msg.clock.p[i] > clock->p[i])
            clock->p[i] = msg.clock.p[i];
    }

    PrintClock("Recebimento de mensagem", clock);
}

void process0(void) {
    Clock clock = {{0,0,0}};
    PrintClock("Estado inicial", &clock);

    Event(&clock);
    Send(1, &clock);
    Receive(&clock);
    Send(2, &clock);
    Receive(&clock);
    Send(1, &clock);
    Event(&clock);
    Event(&clock);
    Receive(&clock);
    Send(2, &clock);
    Receive(&clock);
    Send(1, &clock);
}

void process1(void) {
    Clock clock = {{0,0,0}};
    PrintClock("Estado inicial", &clock);

    Send(0, &clock);
    Receive(&clock);
    Receive(&clock);
    Receive(&clock);
    Send(0, &clock);
    Event(&clock);
    Receive(&clock);
    Send(2, &clock);
}

void process2(void) {
    Clock clock = {{0,0,0}};
    PrintClock("Estado inicial", &clock);

    Event(&clock);
    Send(0, &clock);
    Receive(&clock);
    Send(1, &clock);
    Event(&clock);
    Send(0, &clock);
    Receive(&clock);
    Receive(&clock);
}

static void *ThreadReceptora(void *arg) {
    int esperadas = *(const int *) arg;
    Mensagem msg;
    MPI_Status status;

    for (int i = 0; i < esperadas; i++) {
        VerificaMPI(MPI_Recv(msg.clock.p, NUM_PROCESSOS, MPI_INT, MPI_ANY_SOURCE,
                             TAG_CLOCK, MPI_COMM_WORLD, &status), "MPI_Recv");
        msg.processo = status.MPI_SOURCE;
        Enfileira(&fila_recepcao, &msg);
    }
    return NULL;
}

static void *ThreadCentral(void *arg) {
    (void) arg;

    if (meu_rank == 0)
        process0();
    else if (meu_rank == 1)
        process1();
    else
        process2();

    FechaFila(&fila_envio);
    return NULL;
}

static void *ThreadEmissora(void *arg) {
    Mensagem msg;
    (void) arg;

    while (Desenfileira(&fila_envio, &msg)) {
        VerificaMPI(MPI_Send(msg.clock.p, NUM_PROCESSOS, MPI_INT, msg.processo,
                             TAG_CLOCK, MPI_COMM_WORLD), "MPI_Send");
    }
    return NULL;
}

int main(void) {
    int num_procs, nivel_thread;
    pthread_t receptora, central, emissora;

    MPI_Init_thread(NULL, NULL, MPI_THREAD_MULTIPLE, &nivel_thread);
    MPI_Comm_rank(MPI_COMM_WORLD, &meu_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &num_procs);

    if (nivel_thread < MPI_THREAD_MULTIPLE) {
        if (meu_rank == 0)
            fprintf(stderr, "Esta implementação de MPI não suporta "
                            "MPI_THREAD_MULTIPLE\n");
        MPI_Finalize();
        return EXIT_FAILURE;
    }

    if (num_procs != NUM_PROCESSOS) {
        if (meu_rank == 0)
            fprintf(stderr, "Este programa requer exatamente %d processos "
                            "(use: mpiexec -n %d ./rvet_etapa3)\n",
                    NUM_PROCESSOS, NUM_PROCESSOS);
        MPI_Finalize();
        return EXIT_FAILURE;
    }

    IniciaFila(&fila_recepcao);
    IniciaFila(&fila_envio);

    VerificaPthread(pthread_create(&receptora, NULL, ThreadReceptora,
                                   (void *) &RECEBIMENTOS_ESPERADOS[meu_rank]),
                    "pthread_create (receptora)");
    VerificaPthread(pthread_create(&central, NULL, ThreadCentral, NULL),
                    "pthread_create (central)");
    VerificaPthread(pthread_create(&emissora, NULL, ThreadEmissora, NULL),
                    "pthread_create (emissora)");

    pthread_join(receptora, NULL);
    pthread_join(central, NULL);
    pthread_join(emissora, NULL);

    DestroiFila(&fila_recepcao);
    DestroiFila(&fila_envio);

    MPI_Finalize();
    return EXIT_SUCCESS;
}

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#include <sys/stat.h>


#define MAX_TOKENS 256
#define MAX_JOBS 20
#define CMDLINE_MAX 2048
#define PERMS (S_IRUSR | S_IWUSR | S_IRGRP | S_IWGRP | S_IROTH)

typedef struct Command {
    char *argv[MAX_TOKENS]; // argv list for execvp
    int argc;
    char *infile;
    char *outfile;
    char *errfile;
    int background;
} Command;

typedef struct ParsedLine{
    Command cmd1;
    Command cmd2;
    int has_pipe; // 1 if cmd1 | cmd2
} ParsedLine;

typedef enum {
    JOB_RUNNING,
    JOB_STOPPED,
    JOB_DONE
} job_state_t;

typedef struct Job {
    pid_t pgid;
    int used;
    int job_id;
    job_state_t state;
    int notified_done;
    char cmdline[CMDLINE_MAX];
} Job;

static Job job_table[MAX_JOBS];
static int next_job_id =1;
static volatile sig_atomic_t sigchild_pending =0;
static pid_t shell_pgid = -1;

static Job* find_job_by_pgid(pid_t pgid){
    for (int i =0; i<MAX_JOBS; i++){
        if (job_table[i].used && job_table[i].pgid == pgid){
            return &job_table[i];
        }
    }
    return NULL;
}

static Job* most_recent_job(void){
    Job *most_recent = NULL;
    for (int i =0; i<MAX_JOBS; i++){
      if (!job_table[i].used) continue;
      if (!most_recent || job_table[i].job_id > most_recent->job_id){
        most_recent = &job_table[i];
      }
    }
    return most_recent;
}

static Job* most_recent_stopped_job(void){
    Job *most_recent = NULL;
    for (int i =0; i<MAX_JOBS; i++){
        if (!job_table[i].used) continue;
        if (job_table[i].state != JOB_STOPPED) continue;
        if(!most_recent || job_table[i].job_id > most_recent->job_id){
            most_recent = &job_table[i];
        }
    }
    return most_recent;
}

static int alloc_job_slot(void){
    for (int i=0; i<MAX_JOBS; i++){
        if (!job_table[i].used){
            return i;
        }
    }
    return -1;
}

static Job* add_job(pid_t pgid, job_state_t st, const char *cmdline){
    int idx = alloc_job_slot();
    if(idx<0) return NULL;

    job_table[idx].used =1;
    job_table[idx].pgid = pgid;
    job_table[idx].state = st;
    job_table[idx].notified_done =0;
    job_table[idx].job_id = next_job_id++;

    strncpy(job_table[idx].cmdline, cmdline ? cmdline : "", CMDLINE_MAX -1);
    job_table[idx].cmdline[CMDLINE_MAX -1] = '\0';
    return &job_table[idx];
}

static void sigchld_handler(int signo){
    (void)signo;
    sigchild_pending =1;
}

static void init_shell_job_control(void){
    shell_pgid = getpid();

    if (setpgid(shell_pgid, shell_pgid) <0){
        perror("setpgid");
        exit(1);
    }

    if (tcsetpgrp(STDIN_FILENO, shell_pgid)<0){
        perror("tcsetpgrp");
        exit(1);
    }

    signal(SIGINT, SIG_IGN);
    signal(SIGTSTP, SIG_IGN);

    struct sigaction sa;
    sa.sa_handler = sigchld_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART;
    if(sigaction(SIGCHLD, &sa, NULL)<0){
        perror("sigaction");
        exit(1);
    }
}

static void init_command(Command *cmd){
    cmd->argc = 0;
    cmd->infile = NULL;
    cmd->outfile = NULL;
    cmd->errfile = NULL;
    cmd->background = 0;

    for (int i = 0; i < MAX_TOKENS; i++) {
        cmd->argv[i] = NULL;
    }
}
static void init_parsed_line(ParsedLine *p) {
    init_command(&p->cmd1);
    init_command(&p->cmd2);
    p->has_pipe = 0;
}

static int add_arg(Command *cmd, char *tok) {
    if (cmd->argc >= MAX_TOKENS - 1) return -1;
    cmd->argv[cmd->argc++] = tok;
    cmd->argv[cmd->argc] = NULL;
    return 0;
}

// Redirection Helpers
static int redirect_fd_to_file(int target_fd, const char *path, int flags, mode_t mode){
    int fd = open(path, flags, mode);
    if(fd<0) return -1;

    if (dup2(fd,target_fd)<0){
        close(fd);
        return -1;
    }
    close(fd);
    return 0;
}

// Child Process Redirection
static int apply_redirections(const Command *cmd){
    if(cmd->infile){
        if(redirect_fd_to_file(STDIN_FILENO, cmd->infile, O_RDONLY, 0)<0){
            return -1;
        }
    }
    if(cmd->outfile){
        if(redirect_fd_to_file(STDOUT_FILENO, cmd->outfile, O_WRONLY | O_CREAT | O_TRUNC, PERMS)<0){
            return -1;
        }
    }
    if(cmd->errfile){
        if(redirect_fd_to_file(STDERR_FILENO, cmd->errfile, O_WRONLY | O_CREAT | O_TRUNC, PERMS)<0){
            return -1;
        }
    }
    return 0;
}

static void set_child_default_signal(int signo){
    
    (void)signal(signo, SIG_DFL);
}

static int run_pipeline(const Command *left, const Command *right){
    int fds[2];
    if (pipe(fds)<0){
        perror("pipe");
        return -1;
    }

    pid_t pid1 = fork();
    if (pid1<0){
        perror("fork");
        close(fds[0]);
        close(fds[1]);
        return -1;
    }
    
    // Left child
    if (pid1==0){
        set_child_default_signal(SIGINT);
        set_child_default_signal(SIGTSTP);

        if(dup2(fds[1], STDOUT_FILENO)<0) exit(1);

        close (fds[0]);
        close (fds[1]);

        // Apply redirections for left command
        if (apply_redirections(left)<0) exit(1);
        execvp(left->argv[0], left->argv);
        exit(1);

    }

    pid_t pid2 = fork();
    if (pid2<0){
        perror("fork");
        close(fds[0]);
        close(fds[1]);
        waitpid(pid1, NULL, 0);
        return -1;
    }

    // Right child
    if(pid2==0){
        set_child_default_signal(SIGINT);
        set_child_default_signal(SIGTSTP);

        if (dup2(fds[0], STDIN_FILENO)<0) exit(1);
        close (fds[0]);
        close (fds[1]);

        // Apply redirections for right command
        if (apply_redirections(right)<0) exit(1);
        execvp(right->argv[0], right->argv);
        exit(1);
    }

    // Parent process must close both ends of the pipe
    close (fds[0]);
    close (fds[1]);

    // Wait for both children
    int status1 = 0, status2 =0;
    while (waitpid(pid1, &status1, 0)<0 && errno == EINTR) {}
    while(waitpid(pid2, &status2, 0)<0 && errno == EINTR) {}
    
    // // Check for errors in children
    // if ((WIFEXITED(status1) && WEXITSTATUS(status1) == 127) || WIFEXITED(status2) && WEXITSTATUS(status2) == 127){
    //     (void)write(STDOUT_FILENO, "\n", 1);
    // }
    return 0;
}

int run_command(const Command *cmd){
    if(!cmd || !cmd->argv[0]){
        (void)write(STDOUT_FILENO, "\n", 1);
        return 0;
    }

    pid_t pid = fork();
    if(pid<0){
        perror("fork");
        return -1;
    }
    if(pid==0){
        // Child process
        set_child_default_signal(SIGINT);
        set_child_default_signal(SIGTSTP);

        if(apply_redirections(cmd)<0){
            perror("redirection");
            exit(1);
        }

        execvp(cmd->argv[0], cmd->argv);
        perror("execvp");
        exit(1);
    }
        // Parent process
        if(cmd->background){
            return 0;
            // LATER: ADD TO JOB TABLE
        }
        int status =0;
        while(waitpid(pid, &status, 0)<0){
            if(errno == EINTR) continue;
            break;
        }

        if(WIFEXITED(status) && WEXITSTATUS(status) == 127){
            (void)write(STDOUT_FILENO, "\n", 1);
        }
     return 0;
}

int parse_line(char *line, ParsedLine *out){
    init_parsed_line(out);

    if (line == NULL) return -1;

    // Tokenize by whitespace
    char *saveptr = NULL;
    char *tok = strtok_r(line, " \t\r\n", &saveptr);
    if (tok==NULL) return -1; // empty input

    Command *cur = &out->cmd1;

    while(tok !=NULL){

        // Pipe
        if (strcmp(tok, "|")==0){
            out->has_pipe=1;
            cur = &out->cmd2;
            tok = strtok_r(NULL, " \t\r\n", &saveptr);
            continue;
        }

        // Background
        if (strcmp(tok, "&")==0){
            out->cmd1.background =1;
            tok = strtok_r(NULL, " \t\r\n",&saveptr);
            continue;
        }

        // Input redirection
        if (strcmp(tok, "<") == 0) {
            tok = strtok_r(NULL, " \t\r\n", &saveptr);
            if (tok == NULL) break;
            cur->infile = tok;
            tok = strtok_r(NULL, " \t\r\n", &saveptr);
            continue;
        }

        // Output redirection
        if (strcmp(tok, ">") == 0) {
            tok = strtok_r(NULL, " \t\r\n", &saveptr);
            if (tok == NULL) break;
            cur->outfile = tok;
            tok = strtok_r(NULL, " \t\r\n", &saveptr);
            continue;
        }

        // Stderr redirection
        if (strcmp(tok, "2>") == 0) {
            tok = strtok_r(NULL, " \t\r\n", &saveptr);
            if (tok == NULL) break;
            cur->errfile = tok;
            tok = strtok_r(NULL, " \t\r\n", &saveptr);
            continue;
        }
        add_arg(cur, tok);
        tok = strtok_r(NULL, " \t\r\n", &saveptr);
    }

    // If cmd1 has no program name, it's invalid
    if (out->cmd1.argv[0] == NULL) return -1;

    // If we have a pipe, cmd2 must have a program name
    if (out->has_pipe && out->cmd2.argv[0] == NULL) return -1;

    // Project rule: & and | are mutually exclusive
    if (out->has_pipe && out->cmd1.background) return -1;

    return 0;
}

int main(int argc, char *argv[]){

    (void)argc; (void)argv;
    init_shell_job_control();

    char line[2048];
    
    while(1){
        printf("# ");
        fflush(stdout);

        // ctrl+D
        if(!fgets(line,sizeof(line), stdin)){
            break;
        }
        ParsedLine p;
        if(parse_line(line, &p)==0){
            if(p.has_pipe){
                run_pipeline(&p.cmd1, &p.cmd2);
            } else{
                run_command(&p.cmd1);
            }
        } else{
           printf("\n");
        }
    }
    return 0;

}
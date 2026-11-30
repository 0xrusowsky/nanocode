use nanocode_tui::keybindings::{Binding, Section};

const fn key(keys: &'static str, action: &'static str) -> Binding {
    Binding { keys, action }
}

pub const SECTIONS: [Section; 8] = [
    Section {
        title: "Control",
        bindings: &[
            key(
                "esc esc",
                "interrupt the running turn or focused subagent; changes and commands that ran stay",
            ),
            key(
                "ctrl+c",
                "clear the draft; with an empty draft, stop what is running",
            ),
            key(
                "ctrl+c ctrl+c",
                "exit (the footer shows press ctrl+c again to exit for 3 seconds)",
            ),
            key(
                "ctrl+d",
                "exit when the draft is empty and nothing runs; otherwise delete forward",
            ),
            key("ctrl+z", "suspend to the shell; fg resumes"),
            key(
                "ctrl+o",
                "open or close full detail; esc and ctrl+c close it too",
            ),
            key("alt+o", "cycle tool output: collapsed → beautified → raw"),
            key(
                "ctrl+x · ↓ on empty prompt",
                "agent list: switch to a subagent or the main thread; ctrl+x again goes back",
            ),
            key(
                "ctrl+p",
                "model picker, keeping the draft; ctrl+p again closes it",
            ),
            key(
                "ctrl+t",
                "cycle the model's reasoning effort through its levels",
            ),
            key("ctrl+s · /thinking", "thinking dial"),
            key("ctrl+l", "redraw the screen"),
            key(
                "cmd+r",
                "saved sessions (/resume); send or clear the draft first",
            ),
            key("F1 · /keys", "this help; /help browses every command"),
        ],
    },
    Section {
        title: "Write a prompt",
        bindings: &[
            key("enter", "send; while a turn runs, steer it"),
            key("tab", "queue a follow-up for after the running turn"),
            key(
                "enter on empty prompt",
                "steer the latest queued message into the running turn",
            ),
            key(
                "↑ on empty prompt",
                "bring back a steer that waits for a running tool, to edit it",
            ),
            key(
                "tab · alt+u · alt+↑ on empty prompt",
                "take back the latest queued or steer message",
            ),
            key("shift+enter · alt+enter · ctrl+j", "insert a newline"),
            key(
                "\\ then enter",
                "replace the backslash with a newline; works in every terminal",
            ),
            key(
                "↑ / ↓",
                "move between lines; at the first or last line, go to the start or end of the draft, then browse earlier prompts",
            ),
            key("ctrl+n", "show the next prompt in the history"),
            key("@path", "fuzzy file finder (tab or enter inserts)"),
            key(
                "/command",
                "commands: ↑ / ↓ selects, tab completes, enter runs",
            ),
            key("!command", "run a shell command locally"),
            key("ctrl+v", "attach an image from the clipboard"),
            key("ctrl+r", "recent prompts"),
            key("ctrl+g", "edit the prompt in $EDITOR"),
            key("esc esc", "clear the draft while idle"),
            key("alt+z", "restore the cleared draft"),
            key(
                "esc esc on empty prompt",
                "rewind: fork the session before an earlier prompt and edit it",
            ),
        ],
    },
    Section {
        title: "Move the cursor",
        bindings: &[
            key("← / → · ctrl+b / ctrl+f", "one character"),
            key(
                "alt+← / alt+→ · ctrl+← / ctrl+→ · alt+b / alt+f",
                "one word",
            ),
            key(
                "home / end · ctrl+a / ctrl+e · cmd+← / cmd+→",
                "start or end of the line",
            ),
            key(
                "alt+↑ / alt+↓",
                "previous or next paragraph; a blank line separates paragraphs",
            ),
            key(
                "ctrl+home / ctrl+end · cmd+↑ / cmd+↓",
                "start or end of the draft",
            ),
            key(
                "pgup / pgdn",
                "move through a long draft one page at a time",
            ),
        ],
    },
    Section {
        title: "Select and undo",
        bindings: &[
            key(
                "shift with a movement key",
                "select text, such as shift+← or shift+alt+→; typing replaces the selection",
            ),
            key("cmd+a", "select the whole draft"),
            key("cmd+c", "copy the selection"),
            key("cmd+x", "cut the selection"),
            key("cmd+z · ctrl+_", "undo"),
            key("cmd+shift+z", "redo"),
        ],
    },
    Section {
        title: "Delete text",
        bindings: &[
            key(
                "backspace · ctrl+h",
                "delete the character before the cursor",
            ),
            key("delete · ctrl+d", "delete the character after the cursor"),
            key(
                "alt+backspace · ctrl+backspace",
                "delete the word before the cursor",
            ),
            key("ctrl+w", "delete back to the previous space"),
            key(
                "alt+d · alt+delete · ctrl+delete",
                "delete the word after the cursor",
            ),
            key(
                "ctrl+u · cmd+backspace",
                "delete to the start of the line; at its start, join it to the line above",
            ),
            key("ctrl+k · cmd+delete", "delete to the end of the line"),
            key(
                "ctrl+y",
                "paste the text last deleted with ctrl+w, ctrl+u or ctrl+k",
            ),
        ],
    },
    Section {
        title: "Menus",
        bindings: &[
            key("↑ / ↓", "move"),
            key("enter", "choose the highlighted item"),
            key("typing", "filter a list that shows type to filter"),
            key("esc · ctrl+c", "close the list"),
        ],
    },
    Section {
        title: "Agents and panes",
        bindings: &[
            key(
                "f2",
                "focus the next subagent; past the last returns to the main thread",
            ),
            key(
                "alt+t · /agents",
                "toggle the tree of active subagents; /agents all lists finished ones too",
            ),
            key(
                "/agent #id",
                "focus a subagent, including finished ones; /agent alone returns",
            ),
            key(
                "/stop [#id|role]",
                "close a subagent and its children (not resumable); alone closes the focused one",
            ),
            key(
                "/btw [question]",
                "side pane: a forked side thread beside the chat",
            ),
            key(
                "/btw agent #id · /btw stop #id",
                "side pane: focus or close a subagent the side thread spawned",
            ),
            key(
                "shift+tab · tab · click",
                "switch chat and side pane; tab takes back queued messages first",
            ),
            key(
                "/collapse /split /close /zoom",
                "side pane: merge into its thread, open in a terminal pane, close, full width",
            ),
            key("ctrl+c ctrl+c in the side pane", "close the side pane"),
        ],
    },
    Section {
        title: "Transcript",
        bindings: &[
            key(
                "pgup / pgdn · wheel",
                "scroll the transcript; pgup / pgdn move through a draft taller than its box instead",
            ),
            key(
                "ctrl+home / ctrl+end",
                "transcript top / follow when the draft is empty",
            ),
            key(
                "drag",
                "select transcript rows (scrolls at the edges); release copies them, as raw markdown where whole blocks are selected",
            ),
            key("click", "open the link under the pointer"),
            key(
                "/quiet",
                "one line per reasoning step and tool call; failures keep their output",
            ),
            key("/model /thinking /fast", "harness, model, thinking, speed"),
            key("/resume · /new", "switch sessions"),
            key(
                "/theme /copy /context /skills",
                "theme, copy reply, usage, skills",
            ),
            key(
                "/runner",
                "list, connect, listen, disconnect, stop-listening",
            ),
        ],
    },
];

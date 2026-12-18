# Kafka 101 tutorial

Author: Manoj Madhavan (https://github.com/manoj1madhavan)

## Purpose

A set of static HTML lessons that teach Apache Kafka 4.4 (KRaft mode) hands-on:
the command-line tools first, then the Java producer and consumer. Built from the
[kafka-cli-samples](https://github.com/manoj1madhavan/kafka-cli-samples) and
[Kafka-101](https://github.com/manoj1madhavan/Kafka-101) repos.

| # | Lesson | Page |
|---|---|---|
| 1 | Core ideas (with partition and consumer-group demos) | `concepts.html` |
| 2 | Set up the lab | `setup.html` |
| 3 | Create and manage topics | `topics.html` |
| 4 | Send and read messages | `messages.html` |
| 5 | Consumer groups and offsets | `groups.html` |
| 6 | Retention, compaction and speed | `settings.html` |
| 7 | Producer and consumer in Java | `java.html` |
| 8 | Retries and dead-letter queues | `retry.html` |
| 9 | Command reference (searchable) | `reference.html` |

## Installation

Nothing to install. The pages are plain HTML, CSS and JavaScript with no build step.
Fonts load from Google Fonts; without network the browser falls back to system fonts.

## Usage

Serve the folder and open `index.html`. A local server is needed because some
browsers block scripts on `file://` pages:

```bash
python3 -m http.server 8765 --bind 127.0.0.1
```

Then open http://127.0.0.1:8765/.

To run the commands the lessons show, start the broker from kafka-cli-samples
(`docker compose up -d`) and use its `./kafka` wrapper.

## Configuration

- `assets/site.css` holds the theme (light and dark via `prefers-color-scheme`).
- `assets/site.js` holds the Copy buttons, lesson progress and the interactive demos.
- Lesson progress is stored in the reader's browser (`localStorage` key `kafka101-done`).

## Testing

Open each page through the local server and check:

- no errors in the browser console;
- the demos respond (key → partition, group assignment, offset reset, retry odds);
- the reference search filters commands;
- no sideways scrolling at phone width (~375 px).

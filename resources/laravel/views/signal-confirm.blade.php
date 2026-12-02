<!doctype html>
<html lang="en">
<head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Confirm workflow signal</title>
</head>
<body>
    <main>
        <h1>Send “{{ $signal }}”?</h1>
        <form method="post" action="{{ $action }}">
            <button type="submit">Send signal</button>
        </form>
    </main>
</body>
</html>

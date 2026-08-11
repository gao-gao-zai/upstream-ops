from pathlib import Path


path = Path("/app/flaresolverr_service.py")
source = path.read_text()
token_old = '''    current_value = token_input.get_attribute("value")
    while True:
        click_verify(driver, num_tabs=tabs)
        turnstile_token = token_input.get_attribute("value")
        if turnstile_token:
            if turnstile_token != current_value:
                logging.info(f"Turnstile token: {turnstile_token}")
                return turnstile_token
'''
token_new = '''    turnstile_token = token_input.get_attribute("value")
    if turnstile_token:
        logging.info("Turnstile token was populated before interaction")
        return turnstile_token
    attempt = 0
    while True:
        driver.execute_script("""
            let el = document.getElementById('flaresolverr-focus-reset');
            if (!el) {
                el = document.createElement('button');
                el.id = 'flaresolverr-focus-reset';
                el.style.position = 'fixed';
                el.style.top = '0';
                el.style.left = '0';
                document.body.prepend(el);
            }
            el.focus();
        """)
        tab_count = tabs + (attempt % 8)
        logging.debug(f"Trying Turnstile checkbox after {tab_count} tabs")
        click_verify(driver, num_tabs=tab_count)
        turnstile_token = token_input.get_attribute("value")
        if turnstile_token:
            logging.info("Turnstile token populated after interaction")
            return turnstile_token
        attempt += 1
'''
old = (
    '''        turnstile_challenge_found = False
        for selector in TURNSTILE_SELECTORS:
            found_elements = driver.find_elements(By.CSS_SELECTOR, selector)'''
    + "   \n"
    + '''            if len(found_elements) > 0:
                turnstile_challenge_found = True
                logging.info("Turnstile challenge detected. Selector found: " + selector)
                break
        if turnstile_challenge_found:
'''
)
new = '''        turnstile_challenge_found = False
        wait_seconds = getattr(req, "turnstileWaitInSeconds", 0) or 0
        wait_seconds = max(0, min(int(wait_seconds), 60))
        deadline = time.monotonic() + wait_seconds
        while True:
            for selector in TURNSTILE_SELECTORS:
                found_elements = driver.find_elements(By.CSS_SELECTOR, selector)
                if len(found_elements) > 0:
                    turnstile_challenge_found = True
                    logging.info("Turnstile challenge detected. Selector found: " + selector)
                    break
            if turnstile_challenge_found or time.monotonic() >= deadline:
                break
            time.sleep(0.5)
        if turnstile_challenge_found:
'''
if old not in source:
    raise SystemExit("FlareSolverr source no longer matches the expected 3.5.0 block")
if token_old not in source:
    raise SystemExit("FlareSolverr token extraction no longer matches the expected 3.5.0 block")
pause_old = '        actions.pause(5)\n'
if source.count(pause_old) != 1:
    raise SystemExit("FlareSolverr click delay no longer matches the expected 3.5.0 block")
reset_old = '''        # reset focus
        driver.execute_script("""
            let el = document.createElement('button');
            el.style.position='fixed';
            el.style.top='0';
            el.style.left='0';
            document.body.prepend(el);
            el.focus();
        """)
        time.sleep(1)
'''
if reset_old not in source:
    raise SystemExit("FlareSolverr focus reset no longer matches the expected 3.5.0 block")
message_old = '''    else:
        logging.info("Challenge not detected!")
        res.message = "Challenge not detected!"
'''
message_new = '''    else:
        if turnstile_token:
            logging.info("Turnstile solved!")
            res.message = "Turnstile solved!"
        else:
            logging.info("Challenge not detected!")
            res.message = "Challenge not detected!"
'''
if message_old not in source:
    raise SystemExit("FlareSolverr result message no longer matches the expected 3.5.0 block")
path.write_text(
    source.replace(token_old, token_new, 1)
    .replace(reset_old, "", 1)
    .replace(old, new, 1)
    .replace(pause_old, '        actions.pause(1)\n', 1)
    .replace(message_old, message_new, 1)
)

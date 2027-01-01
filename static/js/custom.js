// <!-- Copy Code -->
function copyCode(elementId, button) {
    // Récupérer le texte du bloc de code cible
    const codeText = document.getElementById(elementId).innerText;
    
    // Utiliser l'API Clipboard pour copier le texte
    navigator.clipboard.writeText(codeText).then(() => {
        // Changer temporairement le bouton pour feedback visuel
        const icon = button.querySelector('i');
        const text = button.querySelector('span');
        
        icon.className = 'fas fa-check text-emerald-400';
        text.innerText = 'Copied!';
        button.classList.add('border-emerald-500/50');
        
        // Remettre l'état initial après 2 secondes
        setTimeout(() => {
            icon.className = 'far fa-copy';
            text.innerText = 'Copy';
            button.classList.remove('border-emerald-500/50');
        }, 2000);
    }).catch(err => {
        console.error('Erreur lors de la copie : ', err);
    });
}

// <!-- Package version -->
// Elements with a data-package-version template ("Now v{version} available") show the
// latest stable version published on PyPI; they keep their text if PyPI cannot be reached.
function showPackageVersion() {
    const elements = document.querySelectorAll('[data-package-version]');
    if (elements.length === 0) {
        return;
    }
    fetch('https://pypi.org/pypi/db-analytics-tools/json')
        .then(response => response.ok ? response.json() : Promise.reject(response.status))
        .then(data => {
            const version = data.info.version;
            // Pre-releases (0.3.0rc1...) are not announced
            if (!/^\d+(\.\d+)*$/.test(version)) {
                return;
            }
            elements.forEach(element => {
                element.textContent = element.dataset.packageVersion.replace('{version}', version);
            });
        })
        .catch(err => console.warn('Cannot fetch the package version from PyPI:', err));
}

document.addEventListener('DOMContentLoaded', showPackageVersion);
